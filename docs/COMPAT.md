# Client compatibility

Which Redis clients have been run against a real `ferrokv-server`, and what
happened. Automated coverage with the `redis` crate is in
`crates/server/tests/`.

| Client | Version | Protocols | Date | Machine | Result |
|---|---|---|---|---|---|
| redis-rs (`redis` crate) | 1.8.1 | RESP2 | every CI run | CI and local | all commands pass |
| redis-py | 8.2.0 | RESP2 and RESP3 | 2026-12-25 | macOS, arm64 | 25 checks per protocol, all as expected |
| redis-cli | - | - | not run yet | - | manual session still to do (PLAN M1) |

## redis-py session (single node)

Checked over both protocols: `PING`, `ECHO`, `CLIENT SETNAME/GETNAME`, `SET`
with `EX`, `PX`, `NX`, `XX GET`, `GET`, `TTL`, `PTTL`, `PEXPIRE`, `PERSIST`, a
key expiring, `INCR`, `INCRBY`, `DECR`, `DECRBY`, `INCR` on text (error text),
`MSET`, `MGET` with a missing key, `EXISTS`, `DEL`, a 1,000-command pipeline
answered in order, and `INFO server`.

## Known differences from Redis

- `EXPIRE` with `NX`, `XX`, `GT` or `LT` returns `ERR Unsupported option`.
- `SET` with `KEEPTTL`, `EXAT` or `PXAT` returns a syntax error.
- A key is gone exactly at its deadline; Redis removes it 1 ms later.
- `COMMAND INFO` returns only the first six fields.
- `INFO` reports `redis_version:7.4.0` for client compatibility; the real
  version is in `ferrokv_version`.

## redis-cli session to run

```
cargo run -p ferrokv-server -- --listen 127.0.0.1:7379
redis-cli -p 7379
> PING
> SET k v EX 2
> GET k
> TTL k
(wait 2 seconds)
> GET k
```
