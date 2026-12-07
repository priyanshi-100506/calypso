package rpc

// RequestVoteArgs is sent by candidates to gather votes during an election.
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
}

// RequestVoteReply is the response to a RequestVote RPC.
type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

// LogEntry represents a single replicated state machine command.
type LogEntry struct {
	Term  uint64
	Op    string
	Key   string
	Value string
}

// AppendEntriesArgs is sent by the leader for heartbeats and log replication.
type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
}

// AppendEntriesReply is the response to an AppendEntries RPC.
type AppendEntriesReply struct {
	Term    uint64
	Success bool
}
