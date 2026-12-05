---
'e2b': minor
'@e2b/python-sdk': minor
---

`files.writeFiles` (and the array form of `files.write` / `files.write_files`) now collects each entry's outcome instead of rejecting the whole batch on the first failure:

- A partial failure rejects with `WriteFilesError` (exported from `e2b` / `e2b.exceptions`) carrying `written` — the `WriteInfo` list of every file already persisted, in deduplicated batch order and with the same element shape as a successful `writeFiles` return — and `failures`, a list of `{ path, error }` / `WriteFileFailure` entries for each failed path. The single-file `files.write(path, data)` / `files.write` keeps resolving to one `WriteInfo` and still rejects with the original mapped error.
- Entries sharing the same `path` within one batch are merged before request bodies are prepared: only the last entry for that path is uploaded, so streamed bodies (`ReadableStream` / `AsyncIterable` / file-like iterables) on dropped duplicates are never consumed twice. Two separate calls to the same path still overwrite (the metadata overwrite behavior is unchanged).
- In the JS SDK, aborting through `opts.signal` stops dispatching entries that have not been sent yet; the call rejects with the signal's abort reason (its `AbortError` identity and reference preserved), with the partial `written`/`failures` report attached, and errors from requests already in flight are recorded but do not replace the abort reason.

Behavior change on the batch failure path: callers that previously caught the underlying request error directly from `writeFiles` now receive `WriteFilesError`; the original error is available as `WriteFilesError.failures[0].error` and as `WriteFilesError.cause`. Per-item failures no longer prevent the remaining entries from being attempted.
