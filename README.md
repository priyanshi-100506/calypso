# CALYPSO

A Raft-backed distributed key-value store written in Go.

## Architecture
- `wal/` — Append-only JSON-lines Write-Ahead Log with `fsync` on every write.
- `statemachine/` — Thread-safe in-memory `KVStateMachine` (`Put`, `Get`, `Delete`, `Snapshot`, `Apply`).
- `node/` — Single-node file-backed KV store (`NewFileBackedNode`) with WAL replay on startup.
- `raft/` — Raft consensus (`Follower`/`Candidate`/`Leader`), persistent `currentTerm`/`votedFor` and log WAL, randomized election timers, `Propose`, `SendHeartbeats`, and `ReadIndex`.
- `rpc/` — `RequestVote` & `AppendEntries` contracts + HTTP/JSON transport (`NewHTTPMux`, `HTTPClient`).
- `cmd/server/` — Multi-process Raft KV HTTP server (`/raft/vote`, `/raft/append`, `/kv/put`, `/kv/get`).
- `cmd/client/` — CLI for single-node `put`/`get`.
- `cmd/chaos/` — In-process 3-node chaos harness with random partitions and linearizability verification.

## Quick Start

Run all unit tests:
```bash
go test ./...
```

Run the chaos harness:
```bash
go run ./cmd/chaos
```

Run a 3-node local cluster:
```bash
go run ./cmd/server -id n1 -addr :8001 -state n1.json -peers http://localhost:8002,http://localhost:8003
go run ./cmd/server -id n2 -addr :8002 -state n2.json -peers http://localhost:8001,http://localhost:8003
go run ./cmd/server -id n3 -addr :8003 -state n3.json -peers http://localhost:8001,http://localhost:8002
```

## Docs
- [ADR.md](ADR.md) — Architecture Decision Records
- [learning_log.md](learning_log.md) — Engineering & Raft learnings
- [blueprint.md](blueprint.md) & [DESIGN.md](DESIGN.md) — System design
