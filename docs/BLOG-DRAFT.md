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

RESULTS_TABLE

## Try it

The simulator runs in the browser at
[ferrokv.vercel.app/sim](https://ferrokv.vercel.app/sim): same Rust core, compiled
to WebAssembly. Cut off the leader, write to it, heal the network, and watch that
write disappear.

## References

- Diego Ongaro and John Ousterhout, [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf)
- Diego Ongaro, [Consensus: Bridging Theory and Practice](https://github.com/ongardie/dissertation)
- [MIT 6.5840 Distributed Systems](https://pdos.csail.mit.edu/6.824/)
- [Porcupine](https://github.com/anishathalye/porcupine), a linearizability checker
