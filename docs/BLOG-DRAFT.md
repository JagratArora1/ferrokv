---
title: "Ten thousand green seeds and two bugs they missed"
description: "Building a Redis-compatible store on a from-scratch Raft, and what deterministic simulation did and did not catch."
date: 2026-12-25
topic: distributed-systems
---

<!-- Draft for Jagrat to edit. Before publishing: check `topic` against the
portfolio's allowed values, set the date, and link the demo video. -->

ferrokv is a key-value store that speaks the Redis protocol and replicates every
write with Raft. The Raft is written from scratch in Rust. The interesting part
was never the happy path. It was finding out how far to trust the tests.

## A core that does nothing by itself

The consensus core has no sockets, files, threads or clock. It takes an input (a
message, a clock tick, a client's proposal) and returns what must happen next:
what to store, what to send, what to apply. etcd's Raft library has the same
shape.

Two programs drive that one core. The server drives it with TCP and a real disk.
The simulator drives it with a fake network, a fake disk and a virtual clock, all
decided by one seed. It drops, delays, duplicates and reorders messages, cuts
links in one direction, and crashes nodes in the middle of a disk write. After
every event it checks Raft's five safety properties. If a check fails, the seed
replays the same run exactly.

To test the checks themselves, the core can be built with deliberate bugs, such
as voting twice in one term. Each one has to be caught.

## Then a review found two bugs

With 10,000 seeds passing, a separate review of the code still found two real
bugs in the core.

**The stuck follower.** A follower was halfway through receiving a snapshot when
the leader died. It then started its own election and kept the half-received
snapshot. If the next leader's snapshot was older, the follower silently ignored
every piece of it and never caught up.

**The stale lease read.** With leases on, a leader may answer reads without
asking the others, because they promise not to elect anyone else for a while. The
promise was only checked for votes in a newer term. A node that had already heard
of the new term from a delayed message gave its vote anyway, and the old leader
could still answer with old data. Leases are off in the server, so this one could
only happen in the core and the simulator.

Both were fixed, each with a test that failed first. Then the simulator was
extended to go after them. It found the lease bug in 3 of 40,000 seeds. It never
found the snapshot bug, not once in 200,000 seeds, so that schedule is now written
out by hand as a test.

That is the lesson worth keeping: a green run covers the situations the scenarios
can reach, and says nothing about the rest.

## The bug that only large values could show

A review of the server found another. The leader deletes expired keys in batches
of up to 256, and each batch is one log entry. Three keys of 6 MiB expiring
together made an entry of almost 19 MB, more than one message between nodes may
hold. It was dropped, retried and dropped again. No write could commit after it,
and electing a new leader did not help, because the entry was already in the log.

The fix is a rule rather than a special case: nothing that cannot be sent may
enter the log.

## Breaking real processes

A chaos harness starts five real servers with a proxy on every link between them.
It kills nodes, cuts links and slows them down while ten clients read and write.
Every request and reply is recorded, and at the end a checker looks for one order
of operations that explains everything the clients saw.

The hard part is a request that times out. The write may have happened, may happen
later, or may never happen. The checker has to allow all three. Guessing either
hides bugs or invents them.

One five-minute run recorded 39,770 operations, 414 of them with an unknown
outcome. The history was linearizable.

## Results

| Setup | Command | Pipeline | Requests/s (median) | Range over runs | p50 | p99 | p99.9 |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 node, fsync off | SET | 1 | 162,134 | 158,433 to 167,931 | 0.19 ms | 0.33 ms | 0.42 ms |
| 1 node, fsync off | SET | 16 | 1,110,066 | 1,092,842 to 1,128,641 | 0.44 ms | 0.76 ms | 1.57 ms |
| 1 node, fsync off | GET | 1 | 166,171 | 103,240 to 168,173 | 0.19 ms | 0.32 ms | 0.39 ms |
| 1 node, fsync off | GET | 16 | 1,916,647 | 1,523,065 to 2,111,544 | 0.25 ms | 0.58 ms | 1.10 ms |
| 1 node, fsync on | SET | 1 | 4,498 | 4,025 to 5,460 | 7.02 ms | 11.00 ms | 17.04 ms |
| 1 node, fsync on | SET | 16 | 86,721 | 85,948 to 88,261 | 5.39 ms | 13.77 ms | 28.70 ms |
| 1 node, fsync on | GET | 1 | 150,114 | 135,505 to 163,007 | 0.20 ms | 0.40 ms | 0.73 ms |
| 1 node, fsync on | GET | 16 | 1,805,059 | 1,699,803 to 1,962,141 | 0.26 ms | 0.59 ms | 1.70 ms |
| 3 nodes, fsync on | SET | 1 | 1,056 | 1,034 to 1,102 | 30.00 ms | 47.12 ms | 51.51 ms |
| 3 nodes, fsync on | SET | 16 | 17,349 | 16,547 to 18,572 | 28.61 ms | 48.20 ms | 74.38 ms |
| 3 nodes, fsync on | GET | 1 | 91,130 | 69,353 to 94,697 | 0.33 ms | 0.73 ms | 2.32 ms |
| 3 nodes, fsync on | GET | 16 | 1,028,747 | 1,025,995 to 1,068,131 | 0.46 ms | 1.21 ms | 3.13 ms |

All nodes, the load generator and the disk share one laptop, so the three-node
numbers are not what three machines would give. With fsync on, macOS uses
`F_FULLFSYNC`, which waits for the drive itself; that sets the speed of `SET`.
The leader and then a follower sync one after the other, and here all three
nodes queue for the same disk.

Killing the leader 20 times, the next write went through after 709 ms in the
median and 962 ms at worst. The raw files and commands are in the repository.

## Try it

The simulator runs in the browser at
[ferrokv.jagratarora.com/sim](https://ferrokv.jagratarora.com/sim): same Rust core, compiled
to WebAssembly. Cut off the leader, write to it, heal the network, and watch that
write disappear.

## References

- Diego Ongaro and John Ousterhout, [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf)
- Diego Ongaro, [Consensus: Bridging Theory and Practice](https://github.com/ongardie/dissertation)
- [MIT 6.5840 Distributed Systems](https://pdos.csail.mit.edu/6.824/)
- [Porcupine](https://github.com/anishathalye/porcupine), a linearizability checker
