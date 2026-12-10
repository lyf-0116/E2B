---
'e2b': minor
'@e2b/python-sdk': minor
---

Add explicit lifecycle classification, same-ID pause recovery, and remaining-TTL queries to the JS and Python SDKs.

- `Sandbox.classifyLifecycle(sandboxId)` and `Sandbox.classify_lifecycle(sandbox_id)` (plus instance methods) classify the control-plane state as `running`, `paused`, `recycled`, or `unknown`. A 404 is reported as `recycled`; other control-plane failures are `unknown` and retain the original error.
- `Sandbox.reconnect(sandboxId)` and `Sandbox.reconnect(sandbox_id)` classify first and resume the original ID only for `running` or `paused` sandboxes. A recycled or unknown state rejects with the existing error type and fields instead of creating a replacement sandbox.
- `Sandbox.getRemainingTime()` returns remaining milliseconds in JS; `Sandbox.get_remaining_time()` returns remaining seconds for Python sync and async. Both read the authoritative `endAt`/`end_at` deadline, including renewals made by the other runtime sharing the sandbox ID.
- `setTimeout` / `set_timeout` now updates the handle's local `endAt` / `end_at` deadline after a successful renewal. Existing thrown error classes and fields are unchanged.

Usage:

```ts
const status = await Sandbox.classifyLifecycle(sandboxId)
if (status.phase === 'paused' || status.phase === 'running') {
  const sandbox = await Sandbox.reconnect(sandboxId)
  console.log(await sandbox.getRemainingTime())
}
```

```python
status = Sandbox.classify_lifecycle(sandbox_id)
if status.phase in {"running", "paused"}:
    sandbox = Sandbox.reconnect(sandbox_id)
    print(sandbox.get_remaining_time())
```
