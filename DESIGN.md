# CALYPSO — Design Decisions

This document is a running log of every significant engineering decision made while building CALYPSO. Update it *at the time you make the decision*, not retroactively — decisions reconstructed after the fact tend to sound cleaner than they actually were, and the messy real reasoning is more valuable, both for your own learning and for interviews.

Each entry follows the same format:

```
## [Decision title]
**Date:**
**Decision:**
**Alternatives considered:**
**Reason:**
**Trade-off / what this costs us:**
**Revisit if:**
```

This log is what connects CALYPSO to DOXA without making it a DOXA clone: DOXA preserves the reasoning behind *human* decisions; this file preserves the reasoning behind *engineering* decisions on the same project. Keep it honest — a design log full of only-correct decisions is less credible and less useful than one that also records a decision you later reversed.

---

## Go instead of Rust
**Date:** [fill in]
**Decision:** Build CALYPSO in Go.
**Alternatives considered:** Rust (for ownership/zero-cost abstraction learning), Python (familiar stack, fastest to write).
**Reason:** The primary learning objective is distributed systems — consensus, replication, concurrency, failure handling — not a new language's ownership model. Go's goroutines and channels map closely onto Raft's concurrent state-machine structure, and Go is the language Raft's most-referenced production implementations (etcd, Hashicorp Raft) are written in, so reference material stays in the target language. Rust would add a second full-time learning curve (borrow checker, lifetimes, async runtime) stacked on top of distributed systems complexity, raising the risk of an unfinished project.
**Trade-off / what this costs us:** No systems-level memory-safety-without-GC story from this project. That story is deferred to a possible future Rust reimplementation once Raft is understood cold.
**Revisit if:** CALYPSO's Go implementation is solid and there's appetite for a "same system, different language" sequel project.

---

## gRPC + Protocol Buffers for RPC
**Date:** [fill in]
**Decision:** Use gRPC with protobuf-defined service contracts for both node-to-node (RequestVote, AppendEntries) and client-to-node (Put, Get) communication.
**Alternatives considered:** Go's built-in `net/rpc`, raw TCP with a custom wire protocol, HTTP/JSON.
**Reason:** Strongly typed RPC contracts make the Raft message formats explicit and self-documenting, and are easy to test in isolation. gRPC also gives built-in support for streaming (useful later for the visualization stage) and deadlines/cancellation via `context`, which matter for timeout-sensitive Raft RPCs.
**Trade-off / what this costs us:** More setup/tooling overhead than `net/rpc` (protoc toolchain, generated code) — not the absolute simplest option for a first Go project.
**Revisit if:** The protobuf tooling becomes a bigger time sink than the RPC logic itself; if so, fall back to `net/rpc` for stage 0-1 and reconsider gRPC once the core protocol is proven.

---

## Static cluster membership initially
**Date:** [fill in]
**Decision:** Cluster membership (the list of node addresses) is fixed at startup via config, not changeable at runtime.
**Alternatives considered:** Dynamic membership changes (joint consensus, as described in the Raft paper's extended version).
**Reason:** Dynamic membership is itself a second, harder consensus problem layered on top of the core protocol. Solving it before the core leader election / replication / commit logic is proven correct would conflate two sources of bugs and slow down the primary learning goal.
**Trade-off / what this costs us:** CALYPSO cannot add or remove nodes without a restart — not production-realistic.
**Revisit if:** Core Raft (stages 0-7) is solid and there's appetite for a stretch goal.

---

## Simple WAL format initially (no premature optimization)
**Date:** [fill in]
**Decision:** Stage 1's WAL uses the simplest workable entry format (e.g., JSON or basic length-prefixed encoding) and calls `fsync` on every write, with no attempt at an optimized binary format or batching.
**Alternatives considered:** A custom binary format with checksums and batched fsync from the start.
**Reason:** The goal of Stage 1 is proving the durability loop works at all: `write → fsync → crash → restart → recover`. Optimizing the format before that loop is correct is solving the wrong problem first.
**Trade-off / what this costs us:** Slower writes, larger log files, no corruption detection (checksums) in the first pass.
**Revisit if:** Stage 1 is proven correct and there's time/interest in a performance pass (binary encoding, checksums, batched fsync, compaction/snapshotting).

---

## Use Porcupine before building a custom linearizability checker
**Date:** [fill in]
**Decision:** Validate CALYPSO's correctness using the existing Porcupine linearizability checker before attempting to write a custom one.
**Alternatives considered:** Implementing a linearizability checker from scratch as part of the core project.
**Reason:** Writing a correctness checker is a project in its own right, separate from building the system being checked. Using a trusted, existing tool first means CALYPSO's own correctness can be proven independently of whether a self-built checker is itself correct — avoiding the awkward situation of two unproven systems checking each other.
**Trade-off / what this costs us:** Less deep hands-on understanding of how linearizability checking itself works, until/unless the optional second-pass custom checker is built.
**Revisit if:** CALYPSO is validated and there's appetite to build a simplified custom checker as a follow-on learning exercise.

---

## CLI-first demo, visualization deferred and optional
**Date:** [fill in]
**Decision:** All core milestones (stages 0-7) are demonstrated via CLI/terminal output. A React visualization dashboard is Stage 8, attempted only if the core system is solid, and is explicitly optional.
**Alternatives considered:** Building the dashboard early/in parallel, as originally planned.
**Reason:** ATHENA, METIS, and DOXA already demonstrate frontend/full-stack polish. CALYPSO's differentiating value is the distributed system itself — a terminal log showing a leader crash, election, and zero data loss under chaos is more credible proof of correctness than a dashboard, and building the dashboard first risks polishing the least important part of the project before the hardest part is proven.
**Trade-off / what this costs us:** Less immediately "impressive-looking" demo for a non-technical audience without the optional Stage 8.
**Revisit if:** Stages 0-7 are complete with time remaining.

---

## [Template for future entries — copy this block]

## [Decision title]
**Date:**
**Decision:**
**Alternatives considered:**
**Reason:**
**Trade-off / what this costs us:**
**Revisit if:**
