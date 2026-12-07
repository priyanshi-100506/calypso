# Learning Log

## 2026-12-05 — Stage 1 & Stage 2 Core
- **Stage 1 (Single-Node Durability)**:
  - Flushing a `bufio.Writer` only pushes bytes to the OS page cache; `file.Sync()` is required to guarantee durability across power loss/crashes.
  - Testing crash-restart durability requires closing the node, reopening from the same `dbPath`, and verifying both recovered keys and continued `lastIndex` progression.
- **Stage 2 (Leader Election Core)**:
  - Raft terms act as a logical clock: any node seeing a higher term immediately steps down to `Follower` and clears `votedFor`.
  - A node grants at most one vote per term (`votedFor == "" || votedFor == candidateID`).
  - Decoupling `raft.Node` from network transport via callback functions (`sendVote`, `sendAppend`) keeps election logic testable without sockets.
- **Stage 3 & Transport (Replication, Partitions, `ReadIndex`)**:
  - Using a 1-based log slice (index 0 dummy `{Term: 0}`) eliminates off-by-one edge cases in `PrevLogIndex`/`PrevLogTerm` consistency checks.
  - Heartbeats must carry `nextIndex`-based `Entries` (not just empty heartbeats) so partitioned/lagging followers automatically catch up after healing.
  - `ReadIndex` prevents stale reads from a deposed leader by confirming majority heartbeat acks before returning `commitIndex`.
- **Stage 4 (Chaos & Log Up-To-Date Safety)**:
  - Without checking `LastLogTerm` / `LastLogIndex` in `RequestVote`, a partitioned/lagging node can win an election and overwrite committed entries.
  - Chaos testing (`cmd/chaos`) caught this linearizability bug immediately where unit tests alone did not.
