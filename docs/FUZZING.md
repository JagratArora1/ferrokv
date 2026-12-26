# Fuzzing

Four [libFuzzer](https://llvm.org/docs/LibFuzzer.html) targets, run through
`cargo-fuzz`, for the code that reads bytes nobody vouches for. The property
tests already feed random bytes to the same parsers; a fuzzer keeps the inputs
that reach new code and builds on them, so it gets much deeper.

| Target | Input | Checked |
|---|---|---|
| `resp` | RESP2 and RESP3 frames, split over reads | no panic; the split does not matter; a frame survives encoding |
| `requests` | what a client sends to a node | no panic in the codec, command parser or store; the split does not matter; a replica fed the encoded entries ends up equal; a snapshot restores the same store |
| `peer` | handshake and peer frames, log commands, snapshot data | no panic; what decodes survives a round trip |
| `wal` | a log of arbitrary records with correct checksums, then cut or with a flipped bit | no panic; recovery gives a log Raft can use, accepts the next entry and returns it all when opened again; a refusal changes no file |

The code is built with AddressSanitizer, overflow checks and debug assertions.

## Running

```bash
cargo install --locked cargo-fuzz --version 0.13.2   # once; needs a C++ compiler
bash scripts/fuzz.sh          # all targets at once, 60 s each
bash scripts/fuzz.sh 600      # longer
```

A finding is saved in `fuzz/artifacts/<target>/`; replay it with
`cd fuzz && RUSTC_BOOTSTRAP=1 cargo fuzz run <target> <file>`, fix the bug, and
add a regression test to the crate itself. `fuzz/seeds/` holds small committed
starting inputs; the corpus that grows from them is not committed (CI caches
its own).

`fuzz/` is a workspace of its own, because libFuzzer needs a C++ compiler and
nothing in the main workspace may. CI (`.github/workflows/fuzz.yml`) runs one
minute per target on every push and ten once a week.

## Does it find bugs?

Each target was tried against a bug planted in a copy of the code (2026-12-26);
the first, third
and fourth were found within 45 seconds:

| Target | Planted bug |
|---|---|
| `resp`, `requests` | a `\r\n` split over two reads is missed |
| `requests` | the deadline of a huge TTL overflows (see below) |
| `peer` | an empty snapshot chunk is indexed |
| `wal` | recovery accepts a log whose terms go backwards |

The TTL bug was **not** found in about 180,000 inputs over three runs: random
changes rarely build a 19-digit number in the right place. The seed
`fuzz/seeds/requests/limits`, with numbers at the edges of 64 bits, was added
for that, and triggers it at once. A clean run is therefore no proof, and
boundary values belong in the seeds and the unit tests.

## Results

No finding in the real code so far. 60 s per target on 2026-12-26, all four at
the same time (macOS, arm64, Apple M5):

| Target | Inputs | Code points covered |
|---|---:|---:|
| `resp` | 287,052 | 451 |
| `requests` | 53,946 | 1,588 |
| `peer` | 620,334 | 2,405 |
| `wal` | 21,880 | 1,230 |
