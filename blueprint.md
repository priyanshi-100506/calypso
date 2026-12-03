# CALYPSO — Project Blueprint
### A Distributed Consensus Key-Value Store (Raft, from scratch, in Go)

---

## 1. Vision

CALYPSO is a distributed key-value database built from scratch on the Raft consensus algorithm. The goal is not "implement Raft" — the goal is to **understand and demonstrate** how a system reaches agreement across unreliable nodes, survives crashes and network partitions, and preserves correctness (linearizability) under chaos.

This project deliberately breaks from the FastAPI → PostgreSQL → React pattern used in ATHENA, METIS, and DOXA. Where those projects prove application/backend engineering ability, CALYPSO proves systems-level ability: concurrency, networking, fault tolerance, and a new language (Go).

**Guiding principle for the whole build:** the system itself is the demo. A terminal log showing a leader crash, an election, and zero data loss is more impressive than any dashboard. Visualization comes last, and is optional.

**Scope discipline:** Stages 0–7 are the real project (roughly 12–14 weeks). Stage 8 (visualization) is optional and should only be attempted if 0–7 are solid — it is polish, not proof. The portfolio-ready milestone is: **5-node cluster + replication + leader failure recovery + partition handling + chaos testing + correctness verification.** Once that exists, CALYPSO is done. Resist the urge to keep adding stages.

---

## 2. Architecture Overview

```
Client (CLI)
   ↓
CALYPSO Node 1 ←→ Node 2 ←→ Node 3 ←→ ... (N nodes)
      ↓              ↓          ↓
    Raft           Raft       Raft
   Module         Module     Module
      ↓              ↓          ↓
     WAL            WAL        WAL
      ↓              ↓          ↓
   State           State      State
   Machine         Machine    Machine
   (in-memory KV)
```

**Per-node components:**
- **RPC layer** — gRPC (or `net/rpc` for stage 0-1 simplicity, migrate to gRPC by stage 2-3) for `RequestVote`, `AppendEntries`, and client-facing `Put`/`Get`.
- **Raft core** — leader election, term management, log replication, commit index tracking. This is the heart of the project.
- **WAL (Write-Ahead Log)** — durable, append-only log of Raft entries, persisted to disk before being acknowledged.
- **State machine** — an in-memory KV store that applies committed log entries in order.
- **Cluster membership / config** — static config to start (hardcoded list of peer addresses), dynamic membership change is a stretch goal.
- **Chaos harness** (separate binary/tooling) — kills nodes, partitions the network, injects latency, on a schedule or via CLI commands.
- **Correctness checker** (separate tool) — records the full history of client operations and verifies linearizability after a chaos run.

**Stack:**
- Go (core language)
- gRPC + Protocol Buffers (node-to-node and client-to-node RPC)
- Custom WAL (flat file, no external DB)
- In-memory state machine (a map, guarded correctly under concurrency)
- Docker + Docker Compose (spinning up an N-node cluster locally)
- Go's built-in race detector + `testing` package
- A linearizability checker (study Porcupine's approach, implement your own or adapt it)
- React (optional, final stage only) for live visualization

---

## 3. Development Philosophy

1. **Never move to the next stage until the current one survives its own chaos test.** A "working" leader election that hasn't been restarted 50 times under `-race` is not working.
2. **Every stage has a CLI-visible demo.** If you can't demonstrate a stage in the terminal, it isn't done.
3. **Concurrency correctness is not optional polish — it is the project.** Run `go test -race` from the first goroutine onward.
4. **Read the Raft paper before writing code for a stage, not after debugging it.** The paper (https://raft.github.io/raft.pdf) is short and precisely answers most "wait, what should happen here?" questions.
5. **Study etcd/Hashicorp Raft implementations only after your own first pass** at each stage — otherwise you're transcribing, not learning.

---

## 4. Stages, Tasks, and Descriptions

### Stage 0 — Go Fundamentals Through Building (Week 1)
**Goal:** Learn just enough Go to build the RPC skeleton. Do not study Go in the abstract — learn it by writing the thing you need.

**Tasks:**
- [ ] Set up Go module (`go mod init calypso`), project folder structure (`/node`, `/raft`, `/wal`, `/statemachine`, `/rpc`, `/cmd/client`, `/cmd/chaos`).
- [ ] Learn goroutines + channels by building a toy concurrent producer/consumer (throwaway code, not part of CALYPSO).
- [ ] Learn Go's `sync` package (`Mutex`, `RWMutex`, `WaitGroup`) — this will guard all shared Raft state.
- [ ] Learn Go's `context` package for RPC timeouts/cancellation.
- [ ] Set up gRPC + protobuf toolchain (`protoc`, Go plugins); write a trivial "ping" RPC between two local processes to confirm the toolchain works.
- [ ] Set up `go test -race` in CI (even a simple GitHub Actions workflow) from day one.

**Description:** This stage produces no CALYPSO functionality — it produces *you*, capable of writing the rest of the project. Don't skip it by copy-pasting Raft code you don't understand yet.

---

### Stage 1 — Single Node KV Store + WAL (Week 2)
**Goal:** A single node that durably stores key-value pairs and survives a restart. No consensus yet — this is the foundation every later stage builds on.

**Tasks:**
- [ ] Design the *simplest possible* WAL entry format (term, index, command type, key, value) — a straightforward struct + JSON or a basic length-prefixed binary encoding is fine. Do not chase an optimal binary format here; that's a Stage 1.5/later optimization, not a blocker.
- [ ] Implement append-only WAL writer with `fsync` on every write. The entire goal of this stage is: `write → fsync → crash → restart → recover`. Nothing fancier.
- [ ] Implement WAL reader that replays entries into the in-memory state machine on startup.
- [ ] Implement the in-memory state machine (`map[string]string` guarded by a mutex) with `Apply(command)`.
- [ ] Build a minimal CLI (`calypso-cli put <key> <value>`, `calypso-cli get <key>`) that talks to a single running node over RPC.
- [ ] Write a test: write N entries, kill the process, restart, verify all N entries are recovered.
- [ ] (Optional, later pass) Once correctness is proven, revisit the WAL format for performance/compaction. Not before.

**Demo:** `PUT name = Priyanshi` → kill the process → restart → `GET name` returns `Priyanshi`.

---

### Stage 2 — Leader Election Only (Weeks 3–4)
**Goal:** Multiple nodes agree on a single leader and re-elect correctly when the leader disappears. No log replication yet — just the election subsystem, done right.

**Tasks:**
- [ ] Implement Raft node states: `Follower`, `Candidate`, `Leader`, as an explicit state machine (not scattered booleans).
- [ ] Implement randomized election timeouts (avoid synchronized elections/livelock — this is a classic first-pass bug).
- [ ] Implement `RequestVote` RPC: term comparison, vote granting rules, `votedFor` persistence.
- [ ] Implement heartbeat (`AppendEntries` with empty entries) sent by the leader to prevent unnecessary elections.
- [ ] Persist `currentTerm` and `votedFor` to disk (must survive a crash — this is a common correctness gap in student implementations).
- [ ] Handle split votes correctly (no leader elected in a term → new election starts, doesn't hang).
- [ ] Write concurrency tests: spin up 3–5 nodes as goroutines/processes, kill the leader, assert a new leader emerges within a bounded time, run under `-race`.

**Demo:**
```
$ calypso-cluster status
Leader: Node 2

$ kill node-2
Node 2: FAILED
Election started...
Node 3: candidate (term 5)
Node 3: LEADER
```

---

### Stage 3 — Log Replication + Commit Index (Weeks 5–7)
**Goal:** Writes on the leader propagate to followers and are only considered committed once a majority acknowledge them. This is the hardest and most important stage — budget real time here, don't rush it to get to the "cooler" chaos stage.

**Tasks:**
- [ ] Extend `AppendEntries` to carry real log entries (not just heartbeats).
- [ ] Implement leader-side per-follower `nextIndex`/`matchIndex` tracking.
- [ ] Implement log consistency check (`prevLogIndex`/`prevLogTerm`) and backtracking when a follower's log diverges.
- [ ] Implement commit index advancement (majority replication rule) on the leader.
- [ ] Implement log entry application to the state machine once committed, in strict order.
- [ ] Handle the "old leader with uncommitted entries" case correctly — a new leader must be able to overwrite conflicting follower entries safely (this is where most naive implementations silently corrupt data).
- [ ] Write a test: 5-node cluster, continuous writes, kill and restart a follower mid-stream, verify it catches up to the correct log state.

**Demo:**
```
Leader: Node 2
PUT name = Priyanshi
Node 2 → replicate → Node 1
                  → Node 3
Commit index: 42
Status: CONSISTENT
```

---

### Stage 4 — Linearizable Reads (Week 8)
**Goal:** Prove that reads reflect the latest committed write, not stale state from a partitioned or lagging node. This is the subtle correctness piece most tutorials skip.

**Tasks:**
- [ ] Implement the naive (wrong) approach first — serve reads directly from local state — and write a test that demonstrates it can return stale data during a partition. (Understanding the failure mode matters as much as fixing it.)
- [ ] Implement the read-index approach: leader confirms it is still leader (via a round of heartbeats) before serving a read.
- [ ] Alternatively/additionally implement lease-based reads as a documented tradeoff (faster, weaker guarantee under clock skew).
- [ ] Write a test that specifically tries to get a stale read from a stepped-down or partitioned leader and asserts it can't happen (or is correctly rejected).

**Demo:** Force a leader into a minority partition, issue a `GET` against it, show it either blocks/errors instead of returning stale data.

---

### Stage 5 — Network Partition Injection (Weeks 9–10)
**Goal:** Simulate split-brain scenarios and prove the minority side cannot make progress, while the majority side continues to serve writes correctly.

**Tasks:**
- [ ] Build a network simulation layer — either a proxy each node's RPC traffic routes through, or Docker network rules, that can "cut" links between specific nodes on command.
- [ ] Implement a partition scenario: split a 5-node cluster into a 2-node and 3-node group.
- [ ] Verify: majority side (3 nodes) elects a leader and keeps serving writes; minority side (2 nodes) cannot elect a leader or commit writes.
- [ ] Heal the partition, verify the minority side's stale/failed leader steps down and re-syncs correctly with no data loss or corruption.

**Demo:**
```
$ chaos partition --group-a node1,node2 --group-b node3,node4,node5
Partition active.
Group A: no leader (2/5, no majority)
Group B: Node 4 elected LEADER (3/5, majority)
Writes continue on Group B.
$ chaos heal
Partition healed. Node 4 remains leader. Group A nodes re-synced.
```

---

### Stage 6 — Chaos Harness (Weeks 11–12)
**Goal:** Move from manually-triggered failures to a continuously running chaos process that randomly kills nodes, partitions the network, and injects latency, while the system keeps serving traffic correctly.

**Tasks:**
- [ ] Build a chaos controller (`cmd/chaos`) that runs on a schedule: random node kill/restart, random partition/heal, random latency injection.
- [ ] Build a load generator that continuously issues `PUT`/`GET` requests against the cluster while chaos runs.
- [ ] Log every client operation (request, response, timestamp) to a shared history file — this feeds Stage 7's checker.
- [ ] Run a long soak test (e.g., chaos + load running for an hour) and confirm the cluster is still consistent and available afterward.

**Demo:** A terminal running chaos + load simultaneously for several minutes, ending in a summary: operations attempted, operations succeeded, no consistency violations detected (pending Stage 7's actual verification).

---

### Stage 7 — Correctness Checker (Weeks 13–14)
**Goal:** Don't just claim linearizability — prove it, mechanically, against the recorded history from Stage 6.

**Tasks:**
- [ ] **First pass — use an established checker, don't build your own yet.** Format your recorded operation history (request/response/timing from Stage 6) to be compatible with [Porcupine](https://github.com/anishathalye/porcupine), an existing, trusted Go linearizability checker. Run it against your chaos soak-test histories.
- [ ] Treat any violation Porcupine finds as a real CALYPSO bug to fix, not a checker quirk to explain away. Fix it, re-run, confirm it passes.
- [ ] Document at least one real bug this process caught in `BUGS.md` — this is one of the most valuable interview stories the whole project can produce.
- [ ] **Second pass — optional, only if time and curiosity allow.** Once CALYPSO is proven correct via Porcupine, implement a simplified linearizability checker yourself, as a *separate learning exercise* on top of an already-validated system. This order matters: prove correctness first, then learn how correctness-checking itself works. Don't block CALYPSO's completion on building your own checker.

**Demo:** `porcupine-check history.log` (or your own checker, if built) → `LINEARIZABLE: no violations found across 10,482 operations` (or, more honestly and just as valuably, a caught violation and the fix that followed, documented in `BUGS.md`).

---

### Stage 8 — Visualization (Optional, Weeks 15–16)
**Goal:** Only after Stages 0–7 are solid, add a live dashboard. This is polish, not proof.

**Tasks:**
- [ ] Stream node state (term, role, leader, commit index) over a WebSocket or SSE endpoint per node.
- [ ] Build a small React dashboard showing cluster topology, current leader, term changes over time, and replication lag per follower.
- [ ] Visualize chaos events (kills, partitions) and correctness checker results live.

**Demo:** The dashboard from your original plan — now backed by a system you've already proven correct without it.

---

## 5. Testing Discipline (applies to every stage)

- `go test -race` on every commit, not just at the end.
- Prefer table-driven tests for Raft state transitions (term comparisons, vote granting rules, log consistency checks).
- Every stage's "done" definition includes: the CLI demo works, AND a test exists that would fail if the behavior regressed.
- Keep a running `BUGS.md` of concurrency bugs you find and fix — this becomes real interview material ("here's a specific race condition I found and how I fixed it").

---

## 6. Reference Material

- Raft paper (primary source, read first): https://raft.github.io/raft.pdf
- The Raft website's interactive visualization (for building intuition before coding): https://raft.github.io/
- etcd's Raft implementation (study *after* your own first pass at each stage)
- Porcupine (linearizability checker, Go) — reference for Stage 7
- Jepsen blog posts — for understanding how real distributed systems get tested and where they fail

---

## 7. Definition of Done (for the portfolio version)

CALYPSO is "interview-ready" when you can, live, in a terminal:
1. Start a 5-node cluster.
2. Show a `PUT` replicate and commit across the cluster.
3. Kill the leader and show correct re-election with no data loss.
4. Partition the cluster and show the minority side correctly refuses to make progress.
5. Run the chaos harness for a few minutes with load running.
6. Run the correctness checker against the resulting history and show it passes (or show a violation you previously caught and explain the fix).

Everything past that (visualization, dynamic membership, snapshotting/log compaction, multi-datacenter awareness) is a stretch goal for after the core story is solid.
