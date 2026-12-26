# ferrokv architecture

This is the detailed design. It describes the target system; anything not yet
built is marked with the milestone that builds it (see [PLAN.md](PLAN.md)).
Section references such as "§5.4" point to the extended Raft paper; "thesis
§4.1" points to Diego Ongaro's PhD thesis.

Contents:
1. [Goals and non-goals](#1-goals-and-non-goals)
2. [Components](#2-components)
3. [The Raft core](#3-the-raft-core-cratesraft)
4. [Data model and protocols](#4-data-model-and-protocols)
5. [Key flows](#5-key-flows)
6. [Storage: WAL and snapshots](#6-storage-wal-and-snapshots-cratesstorage)
7. [Deterministic simulation](#7-deterministic-simulation-cratessim)
8. [Linearizability checker](#8-linearizability-checker-crateslinearizability)
9. [Chaos harness and dashboard](#9-chaos-harness-and-dashboard)
10. [Failure handling](#10-failure-handling)
11. [Security and threat model](#11-security-and-threat-model)
12. [Performance targets and measurement](#12-performance-targets-and-measurement)
13. [Open questions](#13-open-questions)
14. [Deployment and the project site](#14-deployment-and-the-project-site)

## 1. Goals and non-goals

Goals:
- A Redis-compatible key-value store (RESP2, plus RESP3 via `HELLO 3`) that
  `redis-cli` and ordinary Redis client libraries can talk to.
- Replicated across 3–5 nodes by a Raft implementation written from scratch
  (no `openraft`, no `raft-rs`).
- Linearizable reads and writes, demonstrated by a linearizability checker,
  not just claimed.
- Raft safety demonstrated by a deterministic simulator that runs thousands of
  seeded fault scenarios, each reproducible from its seed.
- Honest performance numbers from a load generator.

Non-goals:
- Sharding / Redis Cluster slot semantics. One Raft group holds the whole
  keyspace.
- The full Redis command set, data types other than strings, Lua, pub/sub,
  transactions (`MULTI`), or Redis persistence formats (RDB/AOF).
- Byzantine fault tolerance. Raft assumes crash-stop/crash-recover nodes and
  an unreliable but non-malicious network.
- TLS in the first version (see §11 and §13).

## 2. Components

```mermaid
flowchart LR
    subgraph clients[Clients]
        cli[redis-cli / Redis client libraries]
        lg[ferrokv-loadgen]
    end
    subgraph node[ferrokv-server process: one per node]
        resp[RESP listener<br/>codec + command parser]
        router[Request router<br/>leader check, forward, ReadIndex wait]
        driver[Raft driver task<br/>ticks, Ready loop]
        core[ferrokv-raft<br/>pure state machine]
        kv[KV state machine<br/>strings + TTLs]
        wal[ferrokv-storage<br/>WAL + snapshots]
        peer[Peer transport<br/>TCP, length-prefixed postcard]
    end
    cli --> resp
    lg --> resp
    resp --> router
    router --> driver
    driver <--> core
    driver --> wal
    driver --> kv
    driver <--> peer
    peer <--> others[(other nodes)]
```

| Crate | Kind | Responsibility | Depends on |
|---|---|---|---|
| `crates/raft` (`ferrokv-raft`) | lib | Pure Raft state machine. Inputs: messages, proposals, ticks, persistence acks. Outputs: messages, entries/hard state to persist, committed entries, read states. No I/O, no async, no wall clock. | serde, thiserror, tracing, rand, rand_chacha |
| `crates/storage` (`ferrokv-storage`) | lib | Segmented WAL with CRC per record, `fsync`, crash recovery, snapshot files, compaction. Synchronous `std::fs`. | ferrokv-raft |
| `crates/server` (`ferrokv-server`) | lib + bin | tokio runtime, RESP codec, command parsing, KV state machine with TTLs, Raft driver, peer networking, request forwarding, `INFO`/`RAFT.*` commands. | raft, storage, tokio, tokio-util, bytes, postcard, clap, tracing |
| `crates/sim` (`ferrokv-sim`) | lib (+ tests) | Deterministic simulator: N cores, fake network and clock, faults, crash/restart with simulated durable state, invariant checks, client histories. | raft, linearizability, rand, rand_chacha |
| `crates/linearizability` | lib | Wing–Gong/Porcupine-style checker over recorded histories, generic over a `Model`. | (std only) |
| `crates/loadgen` (`ferrokv-loadgen`) | bin | Load generator: connections × pipeline depth, GET/SET mix, latency histogram, JSON + Markdown output. | tokio, clap, hdrhistogram (M10) |
| `crates/chaos` (`ferrokv-chaos`) | lib + bin | Spawns real server processes, TCP proxy per peer link, kill/restart/partition schedule, records histories, runs the checker. | tokio, linearizability (M9) |
| `crates/dashboard` (`ferrokv-dashboard`) | lib + bin | axum server: SSE stream of node status, one static HTML page, kill/restart/partition buttons wired to the chaos controller. | axum, chaos (M9) |

Dependency rule: `ferrokv-raft` depends on nothing with I/O. `sim` and
`server` both drive the same core; `server` never reaches into core
internals. `linearizability` does not depend on any ferrokv crate.

## 3. The Raft core (`crates/raft`)

### 3.1 Shape: a sans-I/O state machine

The core is a plain struct, `RaftNode`, driven by one method that takes an
input and returns everything the driver must do. This is the same shape as
etcd's `raft` package (its `Ready` struct), and it is what lets the simulator
run the exact production code with a fake network and clock.

```rust
// Sketch; the real types land in M2–M3.
pub enum Input {
    Tick,                                  // one logical clock tick
    Message(Envelope),                     // from a peer
    Propose { id: ProposalId, data: Vec<u8> },
    ReadIndex { id: ReadId },              // linearizable read request (M6)
    Persisted { up_to: LogIndex, term: Term }, // storage finished fsync
    Applied { up_to: LogIndex },           // state machine caught up
    ProposeConfChange { id: ProposalId, change: ConfChange }, // M8
}

pub struct Ready {
    pub hard_state: Option<HardState>,     // persist BEFORE sending messages
    pub truncate_from: Option<LogIndex>,   // conflicting suffix to drop
    pub entries: Vec<Entry>,               // append to the WAL, then fsync
    pub messages: Vec<Envelope>,           // send after the above is durable
    pub committed: Vec<Entry>,             // apply to the KV state machine
    pub read_states: Vec<ReadState>,       // reads that may now be served
    pub snapshot: Option<SnapshotMeta>,    // install this snapshot (M7)
    pub proposals_dropped: Vec<(ProposalId, NotLeader)>, // redirect hints
}

impl RaftNode {
    pub fn new(config: Config, durable: DurableState, rng: DeterministicRng) -> Self;
    pub fn step(&mut self, input: Input) -> Ready;
    pub fn status(&self) -> Status;        // role, term, leader, commit, applied, log len
}
```

Rules the driver must follow (the persistence contract):
1. Write `hard_state` and `entries` (after `truncate_from`) and `fsync` them
   before sending any message in the same `Ready`. A vote or an
   append acknowledgement must never be sent for state that could be lost.
2. Feed `Persisted` back so the leader can count its own log toward the
   commit quorum (the leader's own entries count only once durable).
3. Apply `committed` in order, exactly once, then feed `Applied`.

### 3.2 Durable and volatile state

Durable (`HardState` + log): `current_term`, `voted_for`, the log entries, and
the latest snapshot's metadata. Volatile: role, `commit_index`, `last_applied`,
leader id, election timer, per-peer `next_index`/`match_index`, in-flight
ReadIndex requests. `commit_index` is not persisted; it is rebuilt from the
leader after restart (§5.3, Figure 2).

### 3.3 Time

The core only knows ticks. The server ticks every 10 ms (configurable); the
simulator ticks a virtual clock. The server's defaults are 5 ticks per
heartbeat and an election timeout of 50 to 100 ticks (0.5 to 1 s), because an
fsync blocks the driver (D-027). The core's own defaults: heartbeat interval 1,
election timeout base 10 (sampled uniformly from `[10, 20)` per §5.2),
pre-vote and check-quorum windows equal to the election timeout base.
`ElectionTimeout` in `src/timer.rs` already implements the sampling.

### 3.4 Leader election (M2)

- Followers that hear nothing from a leader for their randomized timeout
  start a **pre-vote** round (thesis §9.6): they ask peers whether they would
  grant a vote for `term + 1` without anyone incrementing their term. Only if
  a majority says yes does the node become a candidate and increment its term.
  This stops a node that was partitioned away from disrupting a healthy
  cluster when it rejoins.
- A node grants a (pre-)vote only if the candidate's log is at least as
  up-to-date as its own (§5.4.1: compare last term, then last index) and, for
  real votes, it has not voted for someone else in this term.
- A node that has heard from a current leader within the minimum election
  timeout ignores RequestVote (thesis §4.2.3), which also protects against
  removed servers disrupting the cluster.
- **Check-quorum**: a leader that has not heard from a majority within an
  election timeout steps down. Pre-vote without check-quorum can deadlock
  under some partial partitions; implement them together and cover the case
  in the simulator (verify the exact failure scenario when implementing).
- A new leader immediately appends a no-op entry in its term, so it can commit
  entries from earlier terms (§5.4.2) and serve ReadIndex (thesis §6.4).
- Optional: leadership transfer with `TimeoutNow` (thesis §3.10), useful for
  graceful restarts and membership changes.

### 3.5 Log replication and commit (M3)

- `AppendEntries` carries `prev_log_index`, `prev_log_term`, entries and
  `leader_commit`. Followers reject on mismatch and include a conflict hint
  (conflicting term and the first index of that term) so the leader can skip
  back a whole term per round trip instead of one index (§5.3, "if desired").
- The leader advances `commit_index` to the highest index replicated on a
  majority **whose entry has the leader's current term** (§5.4.2, Figure 8).
- Flow control: a cap on entries and bytes per `AppendEntries`, and a cap on
  in-flight appends per follower; a follower that is far behind gets a
  snapshot instead (M7).
- Batching: proposals that arrive within one driver loop iteration become one
  `Ready`, so one WAL `fsync` and one `AppendEntries` per follower cover many
  client writes (group commit).

### 3.6 Linearizable reads (M6)

- **ReadIndex** (thesis §6.4): the leader records `read_index = commit_index`,
  confirms it is still leader with a heartbeat round acknowledged by a
  majority, waits until `last_applied >= read_index`, then serves the read
  from local state. Requires the leader to have committed an entry in its
  current term (the no-op above).
- **Lease reads** (thesis §6.4.1, optional flag): after a successful heartbeat
  round the leader may serve reads without another round for a lease period
  shorter than the election timeout, adjusted for a bound on clock drift.
  Unsafe if clocks drift more than the bound; off by default and documented as
  such.
- **Follower reads** (thesis §6.4, `--follower-reads`, D-040): a follower asks
  the leader with `ReadIndex`. The leader confirms the request like a read of its
  own and answers with the index; the follower waits until it has applied that
  index and serves the read itself. The question carries a random number per
  process, so that an answer meant for the process before a restart is not
  mistaken for a new one. Lost questions are given up after an election timeout,
  or as soon as the follower has another leader.
- By default followers do not serve reads from their own state; see §5.3 below
  for forwarding.

### 3.7 Snapshots and compaction (M7)

- When the log since the last snapshot exceeds a threshold (entries or bytes),
  the driver asks the KV state machine for a snapshot at `last_applied`,
  writes it to disk, and tells the core, which discards the log prefix
  (thesis ch. 5).
- A follower whose `next_index` falls below the leader's first log index gets
  `InstallSnapshot`, sent in chunks under the peer frame limit.
- The snapshot includes the cluster configuration in effect at its last index.

### 3.8 Membership changes (M8)

- First: **single-server changes** (thesis §4.1). Only one change may be
  uncommitted at a time, a configuration takes effect as soon as it is
  appended (not when committed), and a leader must commit an entry in its
  current term before proposing a change (the fix Ongaro posted to raft-dev in
  2015 for the single-server bug; cite it in the blog post after re-reading it).
- New servers join as **learners** (non-voting) and are promoted once caught
  up (thesis §4.2.1), so adding a node never reduces availability.
- A leader removed from the configuration steps down after committing the
  change (thesis §4.2.2).
- **Joint consensus** (§6 of the paper, thesis §4.3) for changes of several
  voters at once: `ConfChange::SetVoters` (M11, D-039). The leader appends a
  configuration that holds the new voters and, as `outgoing`, the old ones.
  While it is in effect, elections, commits, reads and check-quorum need a
  majority of both. Once it has committed, the leader appends the final
  configuration by itself. If that leader is lost, the next one finds the joint
  configuration in its log and finishes the change. New voters must be
  caught-up learners.

## 4. Data model and protocols

### 4.1 Identifiers

`NodeId(u64)`, `Term(u64)`, `LogIndex(u64)` (index 0 = before the first
entry), defined in `crates/raft/src/types.rs`.

### 4.2 Log entries

```rust
pub struct Entry { pub term: Term, pub index: LogIndex, pub payload: EntryPayload }
pub enum EntryPayload {
    Noop,                       // appended by every new leader
    Command(Vec<u8>),           // opaque to the core: an encoded KvCommand
    ConfChange(ConfChange),     // M8
}
```

The core treats commands as opaque bytes. The server encodes `KvCommand` with
postcard:

```rust
pub enum KvCommand {
    Set { key: Bytes, value: Bytes, expires_at_ms: Option<u64>, condition: SetCondition /* None|Nx|Xx */, get: bool },
    Del { keys: Vec<Bytes> },
    IncrBy { key: Bytes, delta: i64 },
    MSet { pairs: Vec<(Bytes, Bytes)> },
    Expire { key: Bytes, expires_at_ms: Option<u64> },   // None = PERSIST
    ExpireDue { keys: Vec<Bytes> },                       // leader-driven expiry
}
```

What goes into the log is `StampedCommand { now_ms, command }`: `now_ms` is the
leader's clock when it proposed the command, and the only time `apply` ever
sees (D-022).

### 4.3 KV state machine and TTLs (M1, replicated from M5)

- State: `HashMap<Bytes, Value>` where `Value { data: Bytes, expires_at_ms: Option<u64> }`,
  plus an expiry index (`BTreeMap<(u64, Bytes), ()>`) for active expiry.
- Determinism rule: applying the same log must give the same state on every
  node. So relative TTLs (`EX`, `PX`, `EXPIRE`) are converted to absolute
  Unix-millisecond deadlines **by the leader when it proposes the command**,
  never at apply time.
- Reads treat a key whose deadline has passed as missing (lazy expiry), using
  the serving node's clock.
- Memory is reclaimed by **leader-driven active expiry**: the leader
  periodically proposes `ExpireDue { now_ms, keys }` for a bounded batch of
  expired keys; followers never delete on their own. Redis replication works
  the same way (replicas wait for the primary's `DEL`).
- Consequence: TTL precision depends on leader clocks; after a failover a key
  may live slightly longer or shorter if clocks differ. Safety (all replicas
  agree) does not depend on clocks. Record this in the blog post.
- `INCR`/`DECR` on a non-integer value or on overflow returns the Redis error
  text; the error is deterministic, so it is fine to decide at apply time.

### 4.4 Client protocol: RESP

- RESP2 frames (`+ - : $ *`) are parsed by `crates/server/src/resp.rs` with
  explicit limits (bulk 8 MiB, request 12 MiB, 1 Mi array elements, depth 8, 64 KiB lines).
- Inline commands (`PING\r\n`, as typed into telnet) in M1.
- RESP3 (M1): `HELLO 3` switches the connection to RESP3; replies then use
  `_` null, `%` map (for `HELLO`/`INFO`-like replies), `#` booleans where Redis
  does. `HELLO 2` or no `HELLO` keeps RESP2.
- Commands, with Redis semantics (verify each reply shape against the Redis
  docs while implementing):

| Command | Notes |
|---|---|
| `PING [msg]`, `ECHO msg` | local, no Raft |
| `GET key`, `MGET key...`, `EXISTS key...`, `TTL key`, `PTTL key` | reads: ReadIndex on the leader (M6) |
| `SET key value [EX s\|PX ms] [NX\|XX] [GET]` | write through Raft |
| `DEL key...`, `INCR`, `DECR`, `INCRBY`, `DECRBY`, `MSET k v...`, `EXPIRE key s`, `PEXPIRE`, `PERSIST` | writes through Raft |
| `HELLO [2\|3]`, `CLIENT SETNAME/SETINFO/GETNAME`, `SELECT 0`, `COMMAND` (minimal), `QUIT` | connection handling for client libraries |
| `INFO [server\|replication\|raft]` | `# Raft` section: node id, role, term, leader, commit/applied index, log length, snapshot index |
| `RAFT.STATUS`, `RAFT.MEMBERS`, `RAFT.ADDLEARNER id addr`, `RAFT.PROMOTE id`, `RAFT.REMOVE id`, `RAFT.SETVOTERS id [id ...]`, `RAFT.TRANSFER id` | cluster info and admin (M5–M8) |

### 4.5 Peer protocol

- One TCP connection per ordered pair of nodes (outbound from each sender),
  with reconnect and capped exponential backoff.
- Framing: `tokio_util::codec::LengthDelimitedCodec` (4-byte big-endian
  length) with `max_frame_length` = 16 MiB.
- Handshake (protocol version 4), before any other frame:
  1. `Challenge` from the accepting node: protocol version, a random nonce, and
     whether it has a cluster secret.
  2. `SignedHello` from the dialing node: cluster id, protocol version, sending
     and target node id, the sender's client address (for `-MOVED`), a nonce,
     and with a secret an HMAC over all of it and the challenge. A mismatch
     closes the connection.
  3. `Welcome` from the accepting node, with a secret also with an HMAC.
     The dialing node sends nothing before it has checked this.
- With a secret, every later frame ends with a 32-byte HMAC tag over its number
  and content (§11).
- The handshake needs both directions of a link. While one direction is cut, an
  open connection keeps carrying messages the other way, but a new one cannot
  be opened, as with any TCP connection.
- Payload: `postcard`-encoded `PeerFrame`:
  - `Raft(Message)` for `PreVote`, `PreVoteResponse`, `RequestVote`,
    `RequestVoteResponse`, `AppendEntries`, `AppendEntriesResponse`,
    `InstallSnapshot` (chunked), `InstallSnapshotResponse`, `TimeoutNow`,
    `ReadIndex`, `ReadIndexResponse`.
  - `Forward` / `ForwardReply` for follower-to-leader forwarding. The reply
    comes back on the leader's own connection and is chunked. A forwarded
    request is never sent again or forwarded twice, so it cannot run twice.
- Messages may be lost, duplicated or reordered; Raft tolerates all three, so
  the transport does not retry individual messages.

## 5. Key flows

### 5.1 Write (SET) on a 3-node cluster

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader (server)
    participant LC as Leader core
    participant W as Leader WAL
    participant F as Followers (x2)
    C->>L: SET k v EX 10
    L->>L: parse, deadline = now + 10s
    L->>LC: Propose(KvCommand::Set)
    LC-->>L: Ready{entries:[e], messages:[AppendEntries x2]}
    L->>W: append e, fsync
    L->>F: AppendEntries(e)
    F->>F: append e, fsync
    F-->>L: AppendEntriesResponse(match=e.index)
    W-->>L: durable
    L->>LC: Persisted / responses
    LC-->>L: Ready{committed:[e]}
    L->>L: apply e to KV
    L-->>C: +OK
```

The leader sends `AppendEntries` after its own `fsync`, so a commit costs two
fsyncs in sequence. Sending in parallel (thesis §10.2.1) is safe, since the
leader counts itself only once durable, and is a possible optimisation (D-020).

### 5.2 Linearizable read with ReadIndex (M6)

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader
    participant F as Followers
    C->>L: GET k
    L->>L: read_index = commit_index (current-term entry committed?)
    L->>F: heartbeat (AppendEntries, read context)
    F-->>L: ack (majority)
    L->>L: wait until last_applied >= read_index
    L-->>C: $v (or null if missing/expired)
```

### 5.3 Client connected to a follower (M6)

Default mode **forward**: the follower sends the parsed command to the leader
over the peer connection and relays the reply, so plain `redis-cli` and any
client library work against any node. Optional mode **redirect**: reply
`-MOVED 0 <leader client addr>` (Redis Cluster's redirect error) so
cluster-aware clients reconnect; whether `redis-cli -c` follows it for a
non-cluster server must be verified when implementing. If no leader is known,
reply `-TRYAGAIN no leader` (an existing Redis error code; verify how common
clients treat it when implementing).

```mermaid
sequenceDiagram
    participant C as Client
    participant F as Follower
    participant L as Leader
    C->>F: SET k v
    F->>L: Forward{request_id, command}
    L->>L: propose, commit, apply
    L-->>F: ForwardReply{request_id, +OK}
    F-->>C: +OK
```

### 5.4 Election with pre-vote (M2)

```mermaid
sequenceDiagram
    participant A as Node A (timed out)
    participant B as Node B
    participant C as Node C
    A->>B: PreVote(term+1, last log)
    A->>C: PreVote(term+1, last log)
    B-->>A: granted (no leader heard recently, log ok)
    A->>A: majority of pre-votes -> become candidate, term += 1, persist vote
    A->>B: RequestVote(term, last log)
    A->>C: RequestVote(term, last log)
    B->>B: persist term + voted_for, then reply
    B-->>A: granted
    A->>A: leader; append no-op; heartbeat
```

### 5.5 Crash recovery (M4)

```mermaid
sequenceDiagram
    participant S as Server start
    participant ST as Storage
    participant K as KV
    participant R as Raft core
    S->>ST: open data dir
    ST->>ST: load latest valid snapshot (checksum)
    ST->>ST: scan WAL segments, verify CRC per record
    ST->>ST: truncate torn tail of the last segment
    ST-->>S: snapshot + hard state + entries after snapshot
    S->>K: restore from snapshot
    S->>R: RaftNode::new(config, durable state)
    R-->>S: follower, commit index unknown until leader contact
```

## 6. Storage: WAL and snapshots (`crates/storage`)

- Directory layout: `<data_dir>/wal/<first_index:020>.wal` (naming implemented
  in `src/segment.rs`), `<data_dir>/hardstate`, `<data_dir>/snapshots/<index>-<term>.snap`.
- WAL record: `[len: u32 LE][crc32c: u32 LE][kind: u8][payload]`, CRC over
  `kind + payload`. Kinds: `Entry` (postcard; configurations have a
  kind of their own since D-039), `Truncate { from }` and `Batch`
  (fixed little-endian). Every synced batch starts with a `Batch` record that
  holds the segment's random id and the record's own offset.
- Each segment starts with a checksummed 36-byte header and appears by rename
  only once it is synced, so a bad header is always corruption. The header
  carries an epoch that rises with every installed snapshot; segments of an
  older epoch are deleted at recovery.
- Hard state (`term`, `voted_for`) is small: written to `hardstate.tmp`,
  `fsync`, renamed over `hardstate`, then the directory is synced where the OS
  supports it (Linux). On Windows, directory `fsync` is not available through
  `std`; rely on the rename and record this as a known limitation (verify
  `MoveFileEx` write-through semantics when implementing).
- Segments roll at 64 MiB. A new segment is created and synced before use.
- Recovery: verify every record. A bad or short record in the last segment is a
  torn write and is cut off, **unless** an intact `Batch` record follows it: a
  batch is written only after the previous one is synced, so that proves synced
  data was damaged. Then, and for damage in any older segment, the node refuses
  to start. Not detectable: damage inside the very last batch (D-023).
- `fsync` policy: always `sync_data`/`sync_all` before acknowledging (no
  "fsync every second" mode in v1). Group commit amortizes the cost.
- Snapshots: postcard-encoded KV map + metadata + CRC, written to a temp file,
  synced, renamed. Old WAL segments fully covered by the snapshot are deleted.
- The simulator models durability: only state the core asked to persist and
  the driver acknowledged survives a crash; optionally it drops the
  un-acknowledged suffix to model a crash mid-write.

## 7. Deterministic simulation (`crates/sim`)

- **World**: N `RaftNode`s (3 or 5), a virtual clock (`SimClock`), one
  `ChaCha8Rng` from the scenario seed, a message queue ordered by delivery
  time, and simulated durable storage per node.
- **Network model** per message: drop with probability p, delay sampled from a
  range (which reorders messages), duplicate with probability q; partitions
  from a `LinkTable`-like matrix (directed, so one-way partitions are
  possible).
- **Faults**: crash (drop volatile state, keep durable), restart, partition,
  heal, clock pauses for one node. A fault schedule is drawn from the seed.
- **Clients**: simulated clients propose operations and record a history
  (`call`, `return` in virtual time) for the linearizability checker.
- **Invariants checked after every step** (§5.4, Figure 3):
  1. Election safety: at most one leader per term (tracked globally across the
     whole run, not just at one instant).
  2. Leader append-only: a leader never overwrites or deletes its entries.
  3. Log matching: if two logs have an entry with the same index and term,
     the logs are identical up to that index.
  4. Leader completeness: an entry committed in term T is present in the log
     of every leader of a term > T.
  5. State machine safety: no two nodes apply different entries at the same
     index.
  Plus liveness checks with a budget: after faults heal, a leader is elected
  and a proposal commits within K ticks.
- **Reproducibility**: `run_seeds` (`src/seeds.rs`) runs seeds `0..N`
  (`FERROKV_SIM_SEEDS`) or one pinned seed (`FERROKV_SIM_SEED`) and prints a
  replay command on failure. No `HashMap` iteration order, threads or wall
  clock may influence a run; use `BTreeMap` or sorted iteration in the sim and
  the core.
- **Budget**: the default `cargo test` runs a few hundred seeds; a CI job and
  a local soak command run 10,000+.
- **Bug injection check**: each invariant has a test that deliberately breaks
  the core (behind a `cfg(test)` fault flag, e.g. "grant two votes per term")
  and asserts the simulator catches it, so the checker itself is tested.

## 8. Linearizability checker (`crates/linearizability`)

- Input: a `History<I, O>` of operations with call time, return time and
  output, or an unknown outcome (timeout). Types exist in `src/history.rs`.
- Model: the `Model` trait (`src/model.rs`); the KV model is per key.
- Algorithm: Wing & Gong backtracking over minimal (not-yet-linearized,
  earliest-return) operations, with Lowe's memoization of
  `(linearized bitset, model state)` and P-compositionality (check each key's
  sub-history separately), as in Porcupine.
- Unknown outcomes: treated as possibly taking effect at any point after the
  call, or never; their return time is +infinity.
- Output: `Ok` or a counterexample (the longest partial linearization and the
  operation that could not be placed), printable as text for the blog post.
- Tests: hand-written linearizable and non-linearizable histories (stale read,
  lost write, read-your-own-write violation), plus proptest-generated
  histories produced by a sequential execution (always linearizable).

## 9. Chaos harness and dashboard

- `ferrokv-chaos` starts N `ferrokv-server` processes on localhost with
  separate data directories. Each node's peer addresses point to proxy ports
  owned by the harness; each proxy forwards to the real peer port and consults
  a directed link table to drop or delay traffic. No Docker or iptables, so it
  works on Windows.
- Faults: kill (hard terminate via `Child::kill`), restart, isolate a node,
  split the cluster, one-way partitions, delay. Schedules are seeded, but the
  real OS scheduler means runs are not bit-for-bit reproducible (unlike the
  simulator).
- Workload: concurrent clients over RESP recording a history with a monotonic
  clock; the checker runs at the end. Output: a run report (faults, ops,
  verdict) under `chaos-runs/`.
- Dashboard: axum serves `static/index.html` and `GET /events` (SSE, one JSON
  snapshot per 250 ms: per node id, up/down, role, term, leader, commit index,
  log length). `POST /nodes/{id}/kill|restart`, `POST /partition`,
  `POST /heal` call the chaos controller. Status comes from each node's
  `RAFT.STATUS`.

## 10. Failure handling

| Failure | Behaviour |
|---|---|
| Leader crash | Followers time out, pre-vote, elect a new leader within roughly 1–2 election timeouts; in-flight client writes on the old leader return an error or time out (outcome unknown to the client). |
| Follower crash/restart | Recovers WAL + snapshot, rejoins as follower; leader backs `next_index` up or sends a snapshot. |
| Torn write in last WAL segment | Truncated on recovery; those entries were never acknowledged. |
| Corruption in older segments or snapshot | Refuse to start with a clear error; operator wipes the node and re-adds it (M8 tooling). |
| Disk full / `fsync` error | Treat as fatal: log and exit. Continuing after a failed `fsync` is unsafe (the page cache state is unknown). |
| Network partition, minority side | Minority leader steps down via check-quorum; writes there fail with `-TRYAGAIN`; reads fail (ReadIndex cannot get a quorum). |
| Network partition, majority side | Elects or keeps a leader and continues. |
| Partitioned node rejoins | Pre-vote stops it from bumping terms and deposing the leader. |
| Slow follower | Flow control caps in-flight data; snapshot if it falls behind compaction. |
| Client disconnect mid-write | The write may still commit; the client sees an unknown outcome (the checker models this). |
| Peer sends garbage / wrong cluster | Frame or decode error closes the connection; a mismatched `Hello`, a wrong proof or a wrong tag closes it. |
| Clock jump | Raft safety does not depend on clocks. Lease reads (if enabled) and TTL precision do. |

## 11. Security and threat model

ferrokv is a portfolio system meant to run on a trusted local network. The
threat model is explicit so the gaps are honest.

- **Network exposure**: client and peer ports bind to `127.0.0.1` by default.
  Binding elsewhere is an explicit flag, and the node warns about it.
- **Peer authentication** (`auth.rs`, D-038): optional, with a secret that all
  nodes read from a file (`--peer-secret-file`). Both ends of a connection
  prove that they know it (HMAC-SHA-256 over fresh nonces from both), and every
  frame carries a tag over its number and content. Somebody without the secret
  cannot join, take over a node's address, or change, inject, repeat, reorder or
  drop single frames unnoticed. Nodes with and without a secret refuse each
  other.
  - Without a secret, which is the default, anyone who reaches the peer port can
    inject Raft messages and corrupt the cluster. The `cluster_id` check stops
    accidents, not attackers.
  - What it does not do: nothing is encrypted, so keys and values can be read on
    the way. The secret proves membership, not which member: one stolen secret
    or one hostile node compromises the cluster. An attacker can still break
    connections or occupy the 64 places for incoming ones. Changing the secret
    needs a restart of all nodes.
- **Client auth**: optional `requirepass`-style `AUTH` (M6 stretch). No ACLs.
- **TLS**: not in v1. rustls needs a crypto provider; the common ones (`ring`,
  `aws-lc-rs`) need a C compiler, which this Windows GNU setup does not have.
- **Untrusted input**: every length from the wire is bounded before
  allocation (RESP limits in `resp.rs`; peer frame and payload limits in
  `peer.rs`). Array pre-allocation is capped. Recursion depth is capped.
  A proptest checks that arbitrary bytes never panic the RESP parser.
- **Resource exhaustion**: max client connections, per-connection output
  buffer limit (disconnect slow readers), max pending proposals (reply
  `-BUSY`-style error rather than queue unboundedly).
- **Dashboard**: binds to localhost only; mutating endpoints require the
  `x-ferrokv-dashboard` header, which browsers will not attach to cross-site
  form posts (CSRF guard); the page renders values with `textContent` only
  (no HTML injection) and loads no remote scripts.
- **No `unsafe`**: `unsafe_code = "forbid"` workspace-wide.
- **Supply chain**: pinned versions at least 14 days old, lockfile committed,
  `scripts/check_crate_ages.py` in CI, no crates with C build steps.

## 12. Performance targets and measurement

These are goals to steer the design, not results. Real numbers go in the
README only after `ferrokv-loadgen` measures them (M10), with the machine,
OS, build profile and command line stated.

| Scenario | Target (to validate) |
|---|---|
| 1 node, in-memory (no fsync), pipelined GET/SET | within a small factor of Redis on the same machine |
| 3 nodes on localhost, SET with fsync, group commit | throughput limited by fsync rate × batch size, not by CPU |
| 3 nodes, p99 SET latency at 50% of peak throughput | a few fsync times |
| Leader failover (kill -9 leader) | new leader in under 1 s with default timeouts |
| Sim throughput | 10,000 seeds of a 5-node scenario in minutes, not hours |

Measurement method: release build; warm-up then measured window; report
throughput, p50/p90/p99/p99.9 latency from an HDR histogram; at least 3 runs
and the spread; note background load. Microbenchmarks (criterion, M10) for
the RESP parser, WAL append and checker.

## 13. Open questions

1. Follower redirect format: does `redis-cli -c` follow `-MOVED 0 host:port`
   from a server that is not in cluster mode? Verify in M6; keep forwarding as
   the default either way.
2. Lease reads: what clock-drift bound to assume, and should leases be offered
   at all in v1?
3. Peer authentication: decided in M11, an HMAC handshake with RustCrypto
   (D-038).
4. CRC crate for the WAL: `crc32c` (Castagnoli, hardware accelerated) vs
   `crc32fast` (IEEE). Decide in M4 after checking both build without a C
   compiler on the GNU toolchain.
5. Windows durability: directory `fsync` is not exposed by `std` on Windows;
   is `MoveFileEx` with write-through enough for the hard state file?
6. RESP3 scope: which reply types do common clients (go-redis, redis-py,
   node-redis, redis-rs) actually need after `HELLO 3`? Test with at least two.
7. Joint consensus vs single-server only for M8: single-server in M8, joint
   consensus in M11 (D-039).
8. How to drive the KV's active expiry without making the sim
   non-deterministic: the sim must feed `now_ms` from the virtual clock.

## 14. Deployment and the project site

What runs where:

| Part | Where | Why |
|---|---|---|
| `ferrokv-server` nodes, the 3–5 node cluster | the developer's machine (127.0.0.1 by default) | long-running TCP servers with Raft peer connections and a WAL on disk; a serverless platform cannot host them |
| Chaos harness and dashboard (M9) | the developer's machine, localhost only | they spawn, kill and partition real processes |
| Hosted dashboard demo | optional, not started: a small always-free VM, peer ports private, only the dashboard exposed (PLAN M10) | a public demo is nice to have, not required |
| Project site `site/` | Vercel project `ferrokv`, https://ferrokv.jagratarora.com | static files; the only part a serverless host can serve |
| In-browser simulator (M12) | on the project site, in the visitor's browser | `ferrokv-raft` + `ferrokv-sim` compiled to WebAssembly; no server |

The site is plain HTML, CSS and ES modules with no build step. Two pages run
scripts, both on the WebAssembly simulator that CI builds (`crates/sim-wasm`,
`scripts/build_sim_site.sh`) and under the same CSP: the home page, whose
opening screen draws the cluster in plain WebGL2 (`site/home/`, D-033), and
`/sim`. Every other page has no JavaScript. `vercel.json` holds the security
headers, clean URLs and the switch that keeps Git deploys off. Its roadmap repeats PLAN.md's milestone list;
`scripts/check_site.py` fails CI if they differ (DECISIONS D-019).

Deploy flow (`.github/workflows/ci.yml`):

```mermaid
flowchart LR
    pr[pull request] --> ci
    push[push to main] --> ci
    subgraph ci[ci workflow]
        check[check: crate ages, fmt,<br/>clippy, test, build]
        site[site: check_site.py]
        token[vercel-token:<br/>is the secret set?]
    end
    check --> prev[deploy-preview<br/>environment: preview]
    site --> prev
    token --> prev
    check --> prod[deploy-production<br/>environment: production<br/>+ smoke check]
    site --> prod
    token --> prod
```

- Pull request → preview deployment (protected by Vercel Authentication);
  push to `main` → production deployment, then a curl smoke check of the
  public URL. Both run only if every CI job passed, and both use
  `vercel pull` → `vercel build` → `vercel deploy --prebuilt` from `site/`.
- Without the `VERCEL_TOKEN` repository secret the deploy jobs are skipped
  with a notice. `VERCEL_ORG_ID` and `VERCEL_PROJECT_ID` are repository
  variables (the same values as `site/.vercel/project.json` after
  `vercel link`).
- The Vercel project is not connected to the GitHub repository, so only
  Actions deploys it.
- No environment variables or secrets exist on Vercel for this project;
  the site needs none.
