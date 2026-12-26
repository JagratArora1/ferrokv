# ferrokv under faults: a Jepsen-style analysis

2026-12-26. Tested: ferrokv up to commit `9fbf139`, by its own author's test
harness.

This report follows the structure of a [Jepsen](https://jepsen.io) analysis. It
is not one: Jepsen did not take part, its tools were not used, and nobody
independent has repeated the runs.

## Summary

ferrokv claims that every operation on a single key is linearizable, whichever
node a client talks to, while a majority of the nodes can reach each other.

- **No violation in 14 recorded runs** of five real processes: 232,638
  operations in 26 minutes of injected crashes, partitions and delays.
- **The harness can fail.** Of three nodes with a planted consensus bug, it
  caught two in the first 60-second run.
- **It missed the third in seven runs:** a leader that answers reads without
  checking that it still leads. The deterministic simulator does catch that
  class of bug. See [What the harness missed](#what-the-harness-missed).
- **The serious bugs of the project were found by reviewing the code**, not by
  these runs. See [Bugs found on the way](#bugs-found-on-the-way).

A passing run is evidence, not proof: a test like this can show that a bug
exists, never that none does.

## The system and its claims

ferrokv is a key-value store that speaks the Redis protocol. Three to five nodes
replicate one log with a from-scratch implementation of Raft. The claims tested:

| Claim | How ferrokv means to keep it |
|---|---|
| An acknowledged write is never lost | A write is acknowledged once a majority has synced it to disk and the leader has applied it |
| A read returns the latest value | The leader confirms with a majority that it still leads before it answers (ReadIndex) |
| The same holds at every node | Followers forward to the leader or, with `--follower-reads`, ask it for the index and wait until they have applied it |
| An error says what happened | `TRYAGAIN no leader` and `MOVED`: the command had no effect. `UNKNOWN`: a write may or may not take effect |

Not claimed: anything across several keys, availability without a majority, or
safety with `--unsafe-no-fsync`.

## Test design

**Cluster.** Five `ferrokv-server` processes on one laptop (Apple M5, 10 cores,
16 GB, macOS), with fsync on. Every directed link between two nodes passes
through a TCP proxy of its own, so each direction can be cut or delayed
separately. Clients connect to the nodes directly and can therefore still reach
a node that is cut off from its peers.

**Clients.** Ten clients, each with one request in flight and a 20 ms pause
between requests, use five string keys (`SET`, `GET`, `DEL`) and three counters
(`INCR`, `GET`) at a time. The keys are replaced every 10 seconds, which keeps
each history short enough to check. A client moves to a random node with
probability 5% before each request, and to the next node after every error.

**Faults.** A seed determines the schedule. Each fault is held for 1.5 to 5
seconds, with 1 to 3 seconds of calm before it. Every kind is used once before
any is repeated:

| Fault | Times in the 300 s run with seed 3 |
|---|---:|
| Kill the leader (`kill -9`), restart it later | 7 |
| Kill one or two nodes at once | 7 |
| Kill all five nodes at once | 8 |
| Cut the leader off in both directions | 7 |
| Cut one or two nodes off from the rest | 7 |
| Cut one direction of one link | 8 |
| Cut every link into the leader, so that it is heard but hears nobody | 7 |
| Delay everything to and from one node by 20 to 200 ms each way | 7 |

Nodes take a snapshot every 50 kB of log, so compaction and snapshot transfer
run under faults too.

**Checking.** Each request is recorded with its start, its end and its result.
After the last repair every key is read once more, so a write lost late in the
run is still noticed. A Wing–Gong search with memoization, in the style of
[Porcupine](https://github.com/anishathalye/porcupine), then looks for one legal
order of the operations on each key that respects real time.

**Unknown outcomes.** A request that times out (after 1 second), loses its
connection or gets any error other than the two above may have taken effect. The
checker allows it to do so at any later moment, or never. Treating it as failed
would accuse a correct system. The cost is that each unknown outcome gives a real
bug some room to hide: 1.0% of the operations in the seed 3 run.

A run passes only if the history is linearizable, no node exited by itself and
all nodes agree at the end. If the checker gives up, the run does not pass.

## Results

All 14 runs passed.

| Runs | Fault phase | Operations | Setup |
|---|---|---:|---|
| Seeds 1, 2 | 300 s each | 88,511 | default; no snapshots in seed 1 |
| Seed 3 | 300 s | 41,893 | peer authentication and follower reads |
| Seeds 31, 32, 33 | 60 s each | 20,166 | frequent snapshots |
| Seeds 41, 42, 43 | 60 s each | 24,572 | peer authentication |
| Seeds 51, 52, 53 | 60 s each | 21,968 | peer authentication and follower reads |
| Seeds 61, 62 | 60 s each | 35,528 | 40 clients, 16 keys at a time |

They span two days of development, so they did not all test the same build. Each
one is listed in [CHAOS.md](CHAOS.md#recorded-runs).

The seed 3 run in detail: 41,446 operations completed, 15 failed without effect
and 432 had an unknown outcome. The nodes took 114 snapshots, and a follower
installed one from the leader 10 times. The longest stretch without a completed
operation was 5.1 seconds. That includes the faults themselves: with all five
nodes down, nothing can complete.

## Can the harness fail?

A test that always passes proves nothing. So we planted one bug at a time in a
throwaway copy of the source and ran the unchanged harness against it, for 60
seconds per run.

| Planted bug | Result |
|---|---|
| A follower answers reads from its own commit index, without asking the leader | **Caught**, 1 of 1 run |
| A leader commits an entry once it is on its own disk, without a majority | **Caught**, 1 of 1 run |
| A leader answers reads without confirming that it still leads | **Missed**, 0 of 7 runs |
| The same, and a leader without a majority never steps down | **Caught** in 1 of 5 runs |

The first bug, as the checker reported it (shortened). Times are in nanoseconds:

```text
     3. #2 client 4 [194265917, 243059334] Incr -> Integer(3)
     4. #3 client 5 [237907084, 306167334] Incr -> Integer(4)
none of these can come next:
        #4 client 9 [244238209, 244314625] Get -> Value(Some("2"))
```

Client 4 was told that the counter is 3. About 1.2 ms later client 9 asked
another time and got 2.

One of the harness's own tests also runs it against a stand-in store that loses
every 50th write, and requires it to report the violation.

### What the harness missed

A leader that skips the check is wrong only while a newer leader exists and the
old one does not know. Two things hide that here.

**The window is short.** A ferrokv leader steps down after 500 ms without
answers from a majority, and the others wait at least as long before they elect a
new one. The two events nearly coincide.

**Few clients are in the right place.** With stepping down disabled as well, one
run left an old leader in place for about four seconds next to a new one. The
history suggests that only about three requests reached it in that time, all of
them writes, which got stuck. No client read a stale value, so the history was
correct and the checker rightly accepted it.

| Build | 10 clients | 40 clients |
|---|---|---|
| Leader does not confirm reads | 0 of 5 runs caught | 0 of 2 |
| Leader does not confirm reads and never steps down | 0 of 3 | 1 of 2 |
| Correct build | all runs pass | 2 of 2 pass |

So stepping down hides most of this bug, but it is no substitute for the check: a
paused process or a slow clock could widen the window, and the harness injects
neither. For this property we rely on the simulator, which has a planted bug of
the same kind, and on scripted schedules
([`stale_reads.rs`](../crates/sim/tests/stale_reads.rs)). A workload that keeps
some clients reading from a deposed leader would make the harness stronger. That
is not built.

## Bugs found on the way

None of these was found by a chaos run. All are fixed.

- **A stale read with leader leases** (an option of the Raft core that the server
  never turns on). A voter that
  already knew the new term could grant its vote while the old leader's lease was
  still valid. Found by review. The extended simulator then hit it in 3 of 40,000
  seeds ([D-028](DECISIONS.md)).
- **A follower that could never catch up.** A half-received snapshot survived a
  change of leader and blocked an older one from the next leader. Found by
  review. Random simulation did not hit it in 200,000 seeds, so a scripted test
  covers it ([D-028](DECISIONS.md)).
- **A cluster that stopped for good.** Three 6 MiB keys that expired together
  made one 18.9 MB log entry, more than a message between nodes may hold. It was
  retried for ever and blocked every later write. Found by review
  ([D-030](DECISIONS.md)).
- **A gap in the simulator itself.** Its commit check used the cluster
  configuration from after a step instead of before it, and so missed a planted
  bug in joint consensus. Found by planting that bug ([D-039](DECISIONS.md)).

## What these runs do not show

- **Power loss.** `kill -9` ends a process, but the operating system still writes
  out what the process had handed over. A run with fsync switched off passed as
  well, as expected: this harness cannot tell whether fsync works. The simulator
  models lost and torn writes; no run has cut the power of a real machine.
- **Real networks and several machines.** Everything ran on one laptop with one
  disk and one clock. The proxies cut and delay a TCP stream. They do not drop,
  reorder or corrupt single packets.
- **Paused processes and clock faults.** Neither is injected.
- **Membership changes, leases, expiring keys and `SET` options.** They are
  covered by the simulator or by integration tests, but not by this workload.
- **Several keys at once.** Each key is checked by itself, and no claim is made
  beyond that.
- **Long runs.** The longest fault phase was five minutes.

## Reproducing this

```bash
cargo build --release --locked -p ferrokv-server -p ferrokv-chaos
target/release/ferrokv-chaos --nodes 5 --duration 300 --seed 3 --follower-reads
target/release/ferrokv-chaos --nodes 5 --duration 60 --seed 61 \
    --clients 40 --registers 10 --counters 6
```

The recorded seed 3 run also used `--peer-secret-file` with a random secret. A
seed repeats the schedule of faults, not the exact run, because the operating
system decides when each process runs. The report, the full history and the node
logs of a run go to `chaos-runs/`, which is not committed. For a failure that
repeats exactly, use the simulator.

To repeat the test with planted bugs, change a copy of the source, build
`ferrokv-server` there and pass it with `--server-bin`:

| Bug | Change |
|---|---|
| Follower trusts itself (run with `--follower-reads`) | In `on_read_index` (`crates/raft/src/read.rs`), push a `ReadState` with `self.commit_index` instead of sending `Message::ReadIndex` |
| Commit without a majority | Where `crates/raft/src/replication.rs` computes the commit index with `quorum_value`, use `self.persisted_index` |
| Leader does not confirm reads | In `confirm_read` (`read.rs`), take the `has_lease()` branch always |
| Leader never steps down | Remove the call of `tick_check_quorum` in `crates/raft/src/node.rs` |
