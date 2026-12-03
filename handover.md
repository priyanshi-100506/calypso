# CALYPSO Handover

## Current status

CALYPSO is currently a design-first project with a valid roadmap and a minimal Go learning scaffold, but it is not yet a functioning distributed consensus system.

What exists now:
- project blueprint and design documents in `blueprint.md` and `DESIGN.md`
- a basic Go concurrency example in `cmd/playground/main.go`
- empty implementation folders for `node`, `raft`, `rpc`, `wal`, `statemachine`, and `cmd/*`

What does not exist yet:
- working Raft node state machine
- leader election
- vote persistence
- log replication
- commit index logic
- state machine persistence
- client/server RPC contract implementation
- chaos harness
- correctness checker
- cluster integration

## Assessment

The repo is in the earliest stage of the roadmap. It has a strong vision and technical plan, but no core system implementation. The project is best described as a blueprint rather than a working prototype.

The key milestone before any “real” CALYPSO implementation is:
1. build a single-node KV store with WAL recovery
2. add a minimal Raft election loop
3. add replication and commit logic
4. validate under race tests and partitions

## Recommended next steps for the next owner

### 1) Build the foundation first

Create the initial packages:
- `node/`
- `raft/`
- `wal/`
- `statemachine/`
- `rpc/`
- `cmd/client/`
- `cmd/chaos/`

The first implementation should be intentionally small and correct, not ambitious.

### 2) Implement Stage 1 before anything else

Target: single-node durability.

Requirements:
- append-only WAL
- fsync on each write
- state machine recovery after restart
- basic client Put/Get API
- test proving crash-restart durability

This is the first meaningful proof that the project is moving toward a real system.

### 3) Move to leader election only after durable single-node state works

Do not start replication before this is stable.

Requirements:
- follower/candidate/leader states
- election timer
- RequestVote handling
- term and vote persistence
- heartbeat messages to prevent unnecessary elections

### 4) Only then add replication and commit rules

Once election works, add:
- AppendEntries with actual log entries
- nextIndex / matchIndex tracking
- log consistency checks
- majority commit logic
- apply-to-state-machine ordering

### 5) Add tests as the first proof of correctness

Every milestone should have at least one test that would fail if the behavior regressed.

Use:
- Go unit tests
- race testing
- cluster simulation tests
- restart/recovery tests
- partition handling tests

### 6) Add chaos testing only after the core correctness story is stable

The project plan in `blueprint.md` correctly places chaos and correctness checking after the Raft core is proven stable. Any earlier chaos work will likely produce noise rather than useful signal.

## Suggested execution order

1. single-node WAL + KV
2. election loop
3. replication + commit
4. read safety
5. partition tests
6. chaos harness
7. linearizability checker
8. optional visualization

## Ownership note

This repo should be treated as a research and systems-building project, not a feature app. The next person taking it over should focus on correctness and understand that the incremental stages matter more than rushing to the demo layer.

## Recommended first task for the next handoff

The immediate starting task should be:
- implement a minimal durable single-node state machine
- add a basic WAL format
- recover data from disk after restart
- verify with a focused Go test

That is the most important next delivery because it creates the real foundation for the rest of the Raft system.

## Final summary

CALYPSO is not “almost done.” It is a project plan with a learning scaffold. The real implementation work remains entirely ahead.

The next owner should treat the codebase as a clean slate for Stage 1 and work through the roadmap in order without skipping the crucial correctness phases.
