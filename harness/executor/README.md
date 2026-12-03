# Celery frame fixture

`reference-frame.json` is one real `execute_workload` message captured from the reference
stack (Redis `MONITOR`) while `harness/canary/run.sh` ran the `bash` task of
`canary_manual_1`. It pins the wire contract the native executor must produce:
kombu protocol v2 envelope (`body` = base64 JSON `[[args], {}, {callbacks, errbacks, chain, chord}]`),
the `headers`/`properties` maps, and the `ExecuteTask` payload inside `args[0]`.

Fields that are random per run and must be normalized in any comparison:
`headers.id`, `headers.root_id`, `headers.origin`, `headers.argsrepr` (contains the token),
`properties.correlation_id`, `properties.reply_to`, `properties.delivery_tag`, and inside the
token `jti`/`iat`/`nbf`/`exp`.
