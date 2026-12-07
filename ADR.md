# Architecture Decision Records (ADR)

## ADR-001: JSON-Lines Append-Only WAL with `fsync`
- **Status**: Accepted
- **Context**: Stage 1 requires crash-restart durability for single-node state.
- **Decision**: Use newline-delimited JSON in `wal.WAL` and call `file.Sync()` on every `Append`.
- **Trade-offs**: Simple to inspect and debug, at the cost of higher write latency compared to batched binary framing.

## ADR-002: In-Memory `KVStateMachine` with Mutex Protection
- **Status**: Accepted
- **Context**: State machine operations (`Put`, `Get`, `Delete`, `Snapshot`, `Apply`) will be accessed concurrently once RPCs and Raft apply loops run.
- **Decision**: Guard the map with `sync.RWMutex` and keep `Apply` decoupled from disk I/O.
- **Trade-offs**: Clean separation between WAL durability and state machine execution.

## ADR-003: Synchronous In-Process RPC Contracts First
- **Status**: Accepted
- **Context**: Stage 2 needs `RequestVote` and `AppendEntries` before introducing network transport.
- **Decision**: Define `RequestVoteArgs`/`Reply` and `AppendEntriesArgs`/`Reply` in `rpc/` and pass transport callbacks into `raft.Node` (`StartElection`, `SendHeartbeats`).
- **Trade-offs**: Enables fast deterministic unit/cluster tests now and easy swap-in of HTTP/gRPC later.

## ADR-004: HTTP/JSON Transport & `ReadIndex` for Linearizable Reads
- **Status**: Accepted
- **Context**: Moving from in-memory tests to multi-process clusters requires a concrete network transport and read-safety guarantees.
- **Decision**: Add `rpc.NewHTTPMux` and `rpc.HTTPClient` for `/raft/vote` and `/raft/append`, persist Raft log entries to `<statePath>.wal`, and add `Node.ReadIndex` to confirm leadership via heartbeat quorum before serving reads.
- **Trade-offs**: HTTP/JSON is human-readable and easy to debug, with higher serialization overhead than gRPC/protobuf.

## ADR-005: Raft Log Up-To-Date Check & Chaos Linearizability Harness
- **Status**: Accepted
- **Context**: Chaos testing revealed that a lagging node could win an election during a partition and overwrite committed entries.
- **Decision**: Enforce Raft's `LastLogTerm` / `LastLogIndex` up-to-date check in `HandleRequestVote` and validate with `cmd/chaos` and GitHub Actions `-race` CI.
- **Trade-offs**: Guarantees committed entries are never lost across leader failovers.
