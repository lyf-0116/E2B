import type { Transport } from '@connectrpc/connect'
import { describe, expect, it, vi } from 'vitest'

import { ConnectionConfig } from '../../../src/connectionConfig'
import { WriteFilesError } from '../../../src/errors.js'
import type { EnvdApiClient } from '../../../src/envd/api'
import * as sdk from '../../../src/index.js'
import {
  Filesystem,
  WriteFilesError as ReexportedWriteFilesError,
} from '../../../src/sandbox/filesystem'
import type { WriteEntry, WriteInfo } from '../../../src/sandbox/filesystem'

interface RecordedPostInit {
  body?: unknown
  signal?: AbortSignal
  params?: { query?: { path?: string; username?: string } }
  headers?: Record<string, string>
  duplex?: 'half'
}

interface RecordedPost {
  path: string
  init: RecordedPostInit
}

type PostHandler = (
  call: RecordedPost,
  callIndex: number
) => Promise<unknown> | unknown

interface HarnessOptions {
  version?: string
  onPost?: PostHandler
  requestTimeoutMs?: number
}

function writeInfo(path: string): WriteInfo {
  return { name: path.split('/').pop() ?? path, type: 'file', path }
}

function successResponse(path: string) {
  const info = writeInfo(path)
  return {
    data: [info],
    error: undefined,
    response: new Response(JSON.stringify([info]), {
      status: 200,
      headers: { 'content-type': 'application/json' },
    }),
  }
}

function errorResponse(status: number, message: string) {
  return {
    data: undefined,
    error: { message },
    response: new Response(JSON.stringify({ message }), {
      status,
      statusText: message,
      headers: { 'content-type': 'application/json' },
    }),
  }
}

async function responseForRequest(init: RecordedPostInit) {
  if (typeof FormData !== 'undefined' && init.body instanceof FormData) {
    const names = (init.body.getAll('file') as File[]).map((file) => file.name)
    const data = names.map((name) => writeInfo(name))
    return {
      data,
      error: undefined,
      response: new Response(JSON.stringify(data), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      }),
    }
  }
  return successResponse(init.params?.query?.path ?? '')
}

async function bodyText(body: unknown): Promise<string> {
  if (body instanceof Blob) {
    return await body.text()
  }
  if (body instanceof ReadableStream) {
    return await new Response(body).text()
  }
  if (typeof body === 'string') {
    return body
  }
  return ''
}

function createHarness(options: HarnessOptions = {}) {
  const calls: RecordedPost[] = []
  const post = vi.fn(async (_url: string, init: RecordedPostInit) => {
    const call: RecordedPost = {
      path: init.params?.query?.path ?? '',
      init,
    }
    calls.push(call)
    if (options.onPost) {
      return await options.onPost(call, calls.length - 1)
    }
    return await responseForRequest(init)
  })
  const get = vi.fn(async () => ({
    data: undefined,
    response: new Response('', { status: 200 }),
  }))
  const envdApi = {
    version: options.version ?? '0.6.9',
    api: { POST: post, GET: get },
  } as unknown as EnvdApiClient
  const connectionConfig = new ConnectionConfig({
    requestTimeoutMs: options.requestTimeoutMs ?? 0,
  })
  const filesystem = new Filesystem({} as Transport, envdApi, connectionConfig)
  return { filesystem, calls, post, get }
}

describe('Filesystem.writeFiles batch collection', () => {
  it('exports the batch error from the package entry', () => {
    expect(sdk.WriteFilesError).toBe(WriteFilesError)
    expect(ReexportedWriteFilesError).toBe(WriteFilesError)
    expect(WriteFilesError.prototype).toBeInstanceOf(Error)
  })

  it('reports the persisted list and failure entries when one item fails', async () => {
    const paths = Array.from(
      { length: 12 },
      (_, index) => `batch_${String(index).padStart(2, '0')}.txt`
    )
    const failingPath = paths[7]
    const { filesystem, calls } = createHarness({
      onPost: (call) =>
        call.path === failingPath
          ? errorResponse(504, 'simulated timeout')
          : successResponse(call.path),
    })
    const files: WriteEntry[] = paths.map((path) => ({
      path,
      data: `content-${path}`,
    }))

    const error = await filesystem
      .writeFiles(files, { useOctetStream: true })
      .catch((caught) => caught)

    expect(error).toBeInstanceOf(WriteFilesError)
    const batchError = error as WriteFilesError
    // Every deduped entry is attempted, in input order, despite the failure.
    expect(calls.map((call) => call.path)).toEqual(paths)
    expect(batchError.written.map((info) => info.path)).toEqual(
      paths.filter((path) => path !== failingPath)
    )
    expect(batchError.failures).toHaveLength(1)
    expect(batchError.failures[0].path).toBe(failingPath)
    expect(batchError.failures[0].error.message).toContain('simulated timeout')
    expect(batchError.cause).toBe(batchError.failures[0].error)
  })

  it('returns WriteInfo[] in batch order on full success', async () => {
    const paths = ['ok_0.txt', 'ok_1.txt', 'ok_2.txt']
    const { filesystem, calls } = createHarness()
    const files: WriteEntry[] = paths.map((path) => ({ path, data: 'x' }))

    const infos = await filesystem.writeFiles(files, {
      useOctetStream: true,
    })

    expect(Array.isArray(infos)).toBe(true)
    expect(infos.map((info) => info.path)).toEqual(paths)
    expect(calls.map((call) => call.path)).toEqual(paths)
  })

  it('merges duplicate paths to the last entry before preparing bodies', async () => {
    const sentBodies: Record<string, string> = {}
    let droppedPulls = 0
    async function* droppedStream() {
      droppedPulls += 1
      yield new TextEncoder().encode('DROPPED-FIRST')
    }
    async function* lastStream() {
      yield new TextEncoder().encode('LAST-WINS')
    }
    const lastGenerator = lastStream()
    let lastNextCalls = 0
    const originalLastNext = lastGenerator.next.bind(lastGenerator)
    lastGenerator.next = ((...args: [unknown?]) => {
      lastNextCalls += 1
      return originalLastNext(...args)
    }) as typeof lastGenerator.next
    const { filesystem, calls } = createHarness({
      onPost: async (call) => {
        sentBodies[call.path] = await bodyText(call.init.body)
        return successResponse(call.path)
      },
    })
    const files: WriteEntry[] = [
      { path: 'dup.txt', data: droppedStream() },
      { path: 'other.txt', data: 'other-content' },
      { path: 'dup.txt', data: lastGenerator },
    ]

    const infos = await filesystem.writeFiles(files, {
      useOctetStream: true,
    })

    // One POST per distinct path; the duplicate is collapsed to its last entry.
    expect(calls.map((call) => call.path)).toEqual(['dup.txt', 'other.txt'])
    expect(sentBodies['dup.txt']).toBe('LAST-WINS')
    expect(sentBodies['other.txt']).toBe('other-content')
    // The dropped stream's producer is never iterated (merge precedes body prep).
    expect(droppedPulls).toBe(0)
    // The surviving streamed body is consumed exactly once (chunk then done).
    expect(lastNextCalls).toBe(2)
    expect(infos.map((info) => info.path)).toEqual(['dup.txt', 'other.txt'])
  })

  it('deduplicates multipart batches before building the form body', async () => {
    const { filesystem, calls } = createHarness()
    const files: WriteEntry[] = [
      { path: 'mp_dup.txt', data: 'first' },
      { path: 'mp_one.txt', data: 'one' },
      { path: 'mp_dup.txt', data: 'last' },
    ]

    const infos = await filesystem.writeFiles(files)

    expect(calls).toHaveLength(1)
    const form = calls[0].init.body as FormData
    const uploaded = form.getAll('file') as File[]
    expect(uploaded.map((file) => file.name)).toEqual([
      'mp_dup.txt',
      'mp_one.txt',
    ])
    expect(await uploaded[0].text()).toBe('last')
    expect(await uploaded[1].text()).toBe('one')
    expect(infos.map((info) => info.path)).toEqual(['mp_dup.txt', 'mp_one.txt'])
  })

  it('stops dispatching unsent entries on abort and keeps the abort reason', async () => {
    const paths = ['ab_0.txt', 'ab_1.txt', 'ab_2.txt', 'ab_3.txt']
    const started: string[] = []
    const { filesystem } = createHarness({
      onPost: (call) => {
        started.push(call.path)
        return new Promise((_resolve, reject) => {
          call.init.signal?.addEventListener(
            'abort',
            () => reject(call.init.signal?.reason),
            { once: true }
          )
        })
      },
    })
    const controller = new AbortController()
    const files: WriteEntry[] = paths.map((path) => ({ path, data: 'x' }))

    const promise = filesystem.writeFiles(files, {
      useOctetStream: true,
      signal: controller.signal,
    })
    await vi.waitFor(() => expect(started).toEqual(['ab_0.txt']))
    controller.abort()

    const error = await promise.catch((caught) => caught)

    expect(error).toBe(controller.signal.reason)
    expect((error as Error).name).toBe('AbortError')
    // Only the in-flight first entry was sent; the rest were never dispatched.
    expect(started).toEqual(['ab_0.txt'])
    // The partial manifest is attached even on the abort rejection.
    expect((error as { written: WriteInfo[] }).written).toEqual([])
    const abortFailures = (error as { failures: Array<{ path: string }> })
      .failures
    expect(abortFailures).toHaveLength(1)
    expect(abortFailures[0].path).toBe('ab_0.txt')
  })

  it('aligns the single-file write with the batch shape and error mapping', async () => {
    const { filesystem } = createHarness()
    const info = await filesystem.write('only.txt', 'hello', {
      useOctetStream: true,
    })
    expect(Array.isArray(info)).toBe(false)
    expect((info as WriteInfo).path).toBe('only.txt')

    const missing = createHarness({
      onPost: () => errorResponse(404, 'not found'),
    })
    await expect(
      missing.filesystem.write('missing.txt', 'x', { useOctetStream: true })
    ).rejects.toThrow('not found')
  })
})
