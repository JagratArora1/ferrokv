# Client compatibility

Which Redis clients have been run against a real `ferrokv-server`, and what
happened. Automated coverage with the `redis` crate is in
`crates/server/tests/`.

| Client | Version | Protocols | Date | Machine | Result |
|---|---|---|---|---|---|
| redis-rs (`redis` crate) | 1.8.1 | RESP2 | every CI run | CI and local | all commands pass |
| redis-py | 8.2.0 | RESP2 and RESP3 | 2026-12-25 | macOS, arm64 | 25 checks per protocol, all as expected |
| redis-cli | 8.12.2 | RESP2, and a short RESP3 check | 2026-12-26 | macOS, arm64 | as expected, keys expire on time |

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

## redis-cli session (single node)

By Jagrat on 2026-12-26, against `ferrokv-server --listen 127.0.0.1:7379`:

```
$ redis-cli --version
redis-cli 8.12.2
$ redis-cli -p 7379
127.0.0.1:7379> PING
PONG
127.0.0.1:7379> SET k v EX 10
OK
127.0.0.1:7379> GET k
"v"
127.0.0.1:7379> TTL k
(integer) -2
127.0.0.1:7379> GET k
(nil)
127.0.0.1:7379> SET k v EX 2
OK
127.0.0.1:7379> GET k
(nil)
```

`TTL` answered `-2` (no such key), which fits the 10 seconds having passed
before it was typed. A scripted `redis-cli` run on the same server and day
checked the timing: after `SET k v EX 10`, `TTL k` gave 10, then 7 three
seconds later, then `-2` with `GET k` `(nil)` after the deadline. Three keys
set with `EX 2` gave `TTL` 2 and were gone 2.1 seconds later. With `redis-cli
-3` (RESP3), `SET`, `TTL` and `GET` on a missing key also answered as expected.
