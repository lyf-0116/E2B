import { afterAll, afterEach, beforeAll, expect, test } from 'vitest'
import { http, HttpResponse } from 'msw'

import { Sandbox, SandboxError, SandboxNotFoundError } from '../../src'
import { TEST_API_KEY, apiUrl } from '../setup'
import { setupMockApi } from '../mockApi'

const sandboxId = 'sbx-lifecycle-recovery'

const requests: string[] = []
let infoState: 'running' | 'paused' | 'recycled' | 'unknown' = 'paused'
let connectCalls = 0
let createCalls = 0

function detail(state: 'running' | 'paused') {
  return {
    sandboxID: sandboxId,
    templateID: 'base',
    clientID: 'test-client',
    envdVersion: '0.2.4',
    startedAt: new Date(Date.now() - 60_000).toISOString(),
    endAt: new Date(Date.now() + 3_600_000).toISOString(),
    state,
    cpuCount: 1,
    memoryMB: 512,
    diskSizeMB: 1024,
    pausedRetentionSeconds: null,
    expiresAt: null,
  }
}

const server = setupMockApi(
  http.get(apiUrl(`/sandboxes/${sandboxId}`), () => {
    requests.push(`GET /sandboxes/${sandboxId}`)
    if (infoState === 'paused') {
      return HttpResponse.json(detail('paused'))
    }
    if (infoState === 'running') {
      return HttpResponse.json(detail('running'))
    }
    if (infoState === 'recycled') {
      return HttpResponse.json(
        { code: 404, message: 'Sandbox not found' },
        { status: 404 }
      )
    }
    return HttpResponse.json(
      { code: 500, message: 'control plane unavailable' },
      { status: 500 }
    )
  }),
  http.post(apiUrl(`/v2/sandboxes/${sandboxId}/connect`), () => {
    connectCalls += 1
    requests.push(`POST /v2/sandboxes/${sandboxId}/connect`)
    return HttpResponse.json({
      sandboxID: sandboxId,
      templateID: 'base',
      clientID: 'test-client',
      envdVersion: '0.2.4',
    })
  }),
  http.post(apiUrl('/v2/sandboxes'), () => {
    createCalls += 1
    requests.push('POST /v2/sandboxes')
    return HttpResponse.json({
      sandboxID: 'sbx-never-create-on-recovery',
      templateID: 'base',
      clientID: 'test-client',
      envdVersion: '0.2.4',
    })
  }),
  http.post(apiUrl(`/sandboxes/${sandboxId}/timeout`), () => {
    requests.push(`POST /sandboxes/${sandboxId}/timeout`)
    return new HttpResponse(null, { status: 204 })
  })
)

beforeAll(() => server.listen({ onUnhandledRequest: 'error' }))
afterAll(() => server.close())
afterEach(() => {
  requests.length = 0
  connectCalls = 0
  createCalls = 0
  infoState = 'paused'
  server.resetHandlers()
})

test('classifies a paused sandbox as pause, not recycle', async () => {
  const status = await Sandbox.classifyLifecycle(sandboxId, {
    apiKey: TEST_API_KEY,
  })

  expect(status.phase).toBe('paused')
  expect(status.sandboxId).toBe(sandboxId)
  expect(status.info?.state).toBe('paused')
  expect(status.error).toBeUndefined()
})

test('classifies a running sandbox as running', async () => {
  infoState = 'running'

  const status = await Sandbox.classifyLifecycle(sandboxId, {
    apiKey: TEST_API_KEY,
  })

  expect(status.phase).toBe('running')
  expect(status.info?.endAt).toBeInstanceOf(Date)
})

test('classifies a 404 as recycled without throwing', async () => {
  infoState = 'recycled'

  const status = await Sandbox.classifyLifecycle(sandboxId, {
    apiKey: TEST_API_KEY,
  })

  expect(status.phase).toBe('recycled')
  expect(status.error).toBeInstanceOf(SandboxNotFoundError)
  expect((status.error as SandboxNotFoundError).name).toBe(
    'SandboxNotFoundError'
  )
})

test('classifies a control-plane failure as unknown so callers never rebuild blindly', async () => {
  infoState = 'unknown'

  const status = await Sandbox.classifyLifecycle(sandboxId, {
    apiKey: TEST_API_KEY,
    retries: 0,
  })

  expect(status.phase).toBe('unknown')
  expect(status.error).toBeInstanceOf(SandboxError)
  expect((status.error as SandboxError).statusCode).toBe(500)
})

test('reconnects a paused sandbox through the same ID and never creates a replacement', async () => {
  const startedAt = performance.now()
  const recovered = await Sandbox.reconnect(sandboxId, {
    apiKey: TEST_API_KEY,
  })
  const elapsedMs = performance.now() - startedAt

  expect(recovered.sandboxId).toBe(sandboxId)
  expect(connectCalls).toBe(1)
  expect(createCalls).toBe(0)
  expect(requests).toEqual([
    `GET /sandboxes/${sandboxId}`,
    `POST /v2/sandboxes/${sandboxId}/connect`,
  ])
  expect(elapsedMs).toBeLessThan(6_000)
})

test('instance reconnect uses the handle ID and preserves the same handle', async () => {
  const sandbox = new Sandbox({
    sandboxId,
    envdVersion: '0.2.4',
    apiKey: TEST_API_KEY,
  })

  const reconnected = await sandbox.reconnect()

  expect(reconnected).toBe(sandbox)
  expect(sandbox.sandboxId).toBe(sandboxId)
  expect(connectCalls).toBe(1)
  expect(createCalls).toBe(0)
})

test('reconnect rejects a recycled sandbox with the existing not-found error and no connect', async () => {
  infoState = 'recycled'

  await expect(
    Sandbox.reconnect(sandboxId, { apiKey: TEST_API_KEY })
  ).rejects.toBeInstanceOf(SandboxNotFoundError)
  expect(connectCalls).toBe(0)
  expect(createCalls).toBe(0)
})

test('reconnect leaves an unknown failure to the caller instead of guessing', async () => {
  infoState = 'unknown'

  await expect(
    Sandbox.reconnect(sandboxId, { apiKey: TEST_API_KEY, retries: 0 })
  ).rejects.toBeInstanceOf(SandboxError)
  expect(connectCalls).toBe(0)
  expect(createCalls).toBe(0)
})

test('getRemainingTime reads the server deadline and reports nonnegative milliseconds', async () => {
  const remainingMs = await Sandbox.getRemainingTime(sandboxId, {
    apiKey: TEST_API_KEY,
  })

  expect(remainingMs).toBeGreaterThan(3_500_000)
  expect(remainingMs).toBeLessThanOrEqual(3_600_000)
})

test('setTimeout updates the handle deadline immediately and getRemainingTime refreshes it', async () => {
  const sandbox = new Sandbox({
    sandboxId,
    envdVersion: '0.2.4',
    apiKey: TEST_API_KEY,
  })

  const before = Date.now()
  await sandbox.setTimeout(60_000)
  const after = Date.now()

  expect(sandbox.endAt).toBeInstanceOf(Date)
  expect(sandbox.endAt?.getTime()).toBeGreaterThanOrEqual(
    before + 60_000 - 2_000
  )
  expect(sandbox.endAt?.getTime()).toBeLessThanOrEqual(after + 60_000 + 2_000)

  const remainingMs = await sandbox.getRemainingTime()
  expect(remainingMs).toBeGreaterThan(3_500_000)
  expect(sandbox.endAt?.getTime()).toBeGreaterThan(Date.now() + 3_500_000)
})
