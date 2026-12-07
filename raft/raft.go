package raft

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"time"

	"calypso/rpc"
	"calypso/wal"
)

type Role string

const (
	Follower  Role = "follower"
	Candidate Role = "candidate"
	Leader    Role = "leader"
)

type Node struct {
	mu          sync.Mutex
	id          string
	role        Role
	currentTerm uint64
	votedFor    string
	peers       []string
	lastContact time.Time
	statePath   string
	logWAL      *wal.WAL

	log         []rpc.LogEntry // 1-based; index 0 is dummy {Term: 0}
	commitIndex uint64
	lastApplied uint64
	nextIndex   map[string]uint64
	matchIndex  map[string]uint64
	onApply     func(rpc.LogEntry)
}

type persistentState struct {
	CurrentTerm uint64 `json:"currentTerm"`
	VotedFor    string `json:"votedFor"`
}

func NewNode(id string, peers ...string) *Node {
	return &Node{
		id:          id,
		role:        Follower,
		peers:       peers,
		lastContact: time.Now(),
		log:         []rpc.LogEntry{{Term: 0}},
		nextIndex:   make(map[string]uint64),
		matchIndex:  make(map[string]uint64),
	}
}

func NewPersistentNode(id, statePath string, peers ...string) (*Node, error) {
	n := NewNode(id, peers...)
	n.statePath = statePath

	w, err := wal.New(statePath + ".wal")
	if err != nil {
		return nil, fmt.Errorf("open raft log WAL: %w", err)
	}
	n.logWAL = w

	entries, err := wal.ReadAll(statePath + ".wal")
	if err != nil {
		_ = w.Close()
		return nil, fmt.Errorf("read raft log WAL: %w", err)
	}
	for _, e := range entries {
		n.log = append(n.log, rpc.LogEntry{
			Term:  e.Term,
			Op:    e.Operation,
			Key:   e.Key,
			Value: e.Value,
		})
	}

	data, err := os.ReadFile(statePath)
	if err != nil {
		if os.IsNotExist(err) {
			return n, nil
		}
		return nil, fmt.Errorf("read raft state: %w", err)
	}

	var st persistentState
	if err := json.Unmarshal(data, &st); err != nil {
		return nil, fmt.Errorf("unmarshal raft state: %w", err)
	}
	n.currentTerm = st.CurrentTerm
	n.votedFor = st.VotedFor
	return n, nil
}

func (n *Node) persistLocked() {
	if n.statePath == "" {
		return
	}
	_ = os.MkdirAll(filepath.Dir(n.statePath), 0o755)
	data, err := json.Marshal(persistentState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
	})
	if err != nil {
		return
	}
	_ = os.WriteFile(n.statePath, data, 0o600)
}

func (n *Node) ID() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.id
}

func (n *Node) Role() Role {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role
}

func (n *Node) CurrentTerm() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm
}

func (n *Node) VotedFor() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.votedFor
}

func (n *Node) CommitIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.commitIndex
}

func (n *Node) LogLen() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return uint64(len(n.log) - 1)
}

func (n *Node) SetOnApply(fn func(rpc.LogEntry)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.onApply = fn
}

func (n *Node) BecomeCandidate() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.role = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.persistLocked()
}

func (n *Node) BecomeLeader() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.role = Leader
}

func (n *Node) ResetToFollower(term uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.role = Follower
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
		n.persistLocked()
	}
}

func (n *Node) HandleRequestVote(args rpc.RequestVoteArgs) rpc.RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return rpc.RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}

	if args.Term > n.currentTerm {
		n.currentTerm = args.Term
		n.role = Follower
		n.votedFor = ""
		n.persistLocked()
	}

	myLastIdx := uint64(len(n.log) - 1)
	myLastTerm := n.log[myLastIdx].Term
	upToDate := args.LastLogTerm > myLastTerm || (args.LastLogTerm == myLastTerm && args.LastLogIndex >= myLastIdx)

	if (n.votedFor == "" || n.votedFor == args.CandidateID) && upToDate {
		n.votedFor = args.CandidateID
		n.lastContact = time.Now()
		n.persistLocked()
		return rpc.RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
	}

	return rpc.RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
}

func (n *Node) HandleAppendEntries(args rpc.AppendEntriesArgs) rpc.AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return rpc.AppendEntriesReply{Term: n.currentTerm, Success: false}
	}

	if args.Term > n.currentTerm || n.role != Follower {
		if args.Term > n.currentTerm {
			n.currentTerm = args.Term
			n.votedFor = ""
			n.persistLocked()
		}
		n.role = Follower
	}

	n.lastContact = time.Now()

	// Log consistency check.
	if args.PrevLogIndex >= uint64(len(n.log)) || n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		return rpc.AppendEntriesReply{Term: n.currentTerm, Success: false}
	}

	// Append new entries, truncating any conflicting suffix.
	insertAt := args.PrevLogIndex + 1
	for i, entry := range args.Entries {
		idx := insertAt + uint64(i)
		if idx < uint64(len(n.log)) {
			if n.log[idx].Term != entry.Term {
				n.log = n.log[:idx]
				n.log = append(n.log, entry)
			}
		} else {
			n.log = append(n.log, entry)
		}
	}

	if args.LeaderCommit > n.commitIndex {
		lastIdx := uint64(len(n.log) - 1)
		if args.LeaderCommit < lastIdx {
			n.commitIndex = args.LeaderCommit
		} else {
			n.commitIndex = lastIdx
		}
		n.applyCommittedLocked()
	}

	return rpc.AppendEntriesReply{Term: n.currentTerm, Success: true}
}

func (n *Node) applyCommittedLocked() {
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		if n.onApply != nil {
			n.onApply(n.log[n.lastApplied])
		}
	}
}

// Propose appends a command on the leader, replicates it to peers, and commits on majority.
func (n *Node) Propose(
	op, key, value string,
	sendAppend func(peerID string, args rpc.AppendEntriesArgs) (rpc.AppendEntriesReply, bool),
) (uint64, bool) {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return 0, false
	}
	term := n.currentTerm
	id := n.id
	n.log = append(n.log, rpc.LogEntry{Term: term, Op: op, Key: key, Value: value})
	index := uint64(len(n.log) - 1)
	if n.logWAL != nil {
		_ = n.logWAL.Append(wal.LogEntry{
			Index:     index,
			Term:      term,
			Operation: op,
			Key:       key,
			Value:     value,
		})
	}
	peers := append([]string(nil), n.peers...)
	n.mu.Unlock()

	acks := 1
	majority := (len(peers)+1)/2 + 1

	for _, peer := range peers {
		n.mu.Lock()
		nextIdx := n.nextIndex[peer]
		if nextIdx == 0 {
			nextIdx = index
		}
		prevIdx := nextIdx - 1
		prevTerm := n.log[prevIdx].Term
		entries := append([]rpc.LogEntry(nil), n.log[nextIdx:]...)
		commitIdx := n.commitIndex
		n.mu.Unlock()

		reply, ok := sendAppend(peer, rpc.AppendEntriesArgs{
			Term:         term,
			LeaderID:     id,
			PrevLogIndex: prevIdx,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: commitIdx,
		})
		if !ok {
			continue
		}
		if reply.Term > term {
			n.ResetToFollower(reply.Term)
			return 0, false
		}
		if reply.Success {
			n.mu.Lock()
			n.nextIndex[peer] = index + 1
			n.matchIndex[peer] = index
			n.mu.Unlock()
			acks++
		} else {
			n.mu.Lock()
			if nextIdx > 1 {
				n.nextIndex[peer] = nextIdx - 1
			}
			n.mu.Unlock()
		}
	}

	if acks >= majority {
		n.mu.Lock()
		if index > n.commitIndex && n.log[index].Term == n.currentTerm {
			n.commitIndex = index
			n.applyCommittedLocked()
		}
		n.mu.Unlock()
		return index, true
	}

	return index, false
}

// ReadIndex confirms leadership via a heartbeat quorum and returns the current commitIndex.
func (n *Node) ReadIndex(sendAppend func(peerID string, args rpc.AppendEntriesArgs) (rpc.AppendEntriesReply, bool)) (uint64, bool) {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return 0, false
	}
	term := n.currentTerm
	id := n.id
	commitIdx := n.commitIndex
	prevIdx := uint64(len(n.log) - 1)
	prevTerm := n.log[prevIdx].Term
	peers := append([]string(nil), n.peers...)
	n.mu.Unlock()

	acks := 1
	majority := (len(peers)+1)/2 + 1
	for _, peer := range peers {
		reply, ok := sendAppend(peer, rpc.AppendEntriesArgs{
			Term:         term,
			LeaderID:     id,
			PrevLogIndex: prevIdx,
			PrevLogTerm:  prevTerm,
			LeaderCommit: commitIdx,
		})
		if !ok {
			continue
		}
		if reply.Term > term {
			n.ResetToFollower(reply.Term)
			return 0, false
		}
		if reply.Success {
			acks++
		}
	}
	return commitIdx, acks >= majority
}

func (n *Node) Close() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.logWAL != nil {
		return n.logWAL.Close()
	}
	return nil
}

func (n *Node) StartElection(sendVote func(peerID string, args rpc.RequestVoteArgs) (rpc.RequestVoteReply, bool)) bool {
	n.mu.Lock()
	n.role = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.persistLocked()
	term := n.currentTerm
	id := n.id
	lastIdx := uint64(len(n.log) - 1)
	lastTerm := n.log[lastIdx].Term
	peers := append([]string(nil), n.peers...)
	n.mu.Unlock()

	votes := 1
	majority := (len(peers)+1)/2 + 1

	for _, peer := range peers {
		reply, ok := sendVote(peer, rpc.RequestVoteArgs{
			Term:         term,
			CandidateID:  id,
			LastLogIndex: lastIdx,
			LastLogTerm:  lastTerm,
		})
		if !ok {
			continue
		}
		if reply.Term > term {
			n.ResetToFollower(reply.Term)
			return false
		}
		if reply.VoteGranted {
			votes++
		}
	}

	if votes >= majority {
		n.mu.Lock()
		if n.role == Candidate && n.currentTerm == term {
			n.role = Leader
			n.mu.Unlock()
			return true
		}
		n.mu.Unlock()
	}
	return false
}

func randomElectionTimeout() time.Duration {
	return time.Duration(150+rand.Intn(150)) * time.Millisecond
}

// Run starts the background election timer and leader heartbeat loop until ctx is canceled.
func (n *Node) Run(
	ctx context.Context,
	sendVote func(peerID string, args rpc.RequestVoteArgs) (rpc.RequestVoteReply, bool),
	sendAppend func(peerID string, args rpc.AppendEntriesArgs) (rpc.AppendEntriesReply, bool),
) {
	electionTimeout := randomElectionTimeout()
	const heartbeatInterval = 50 * time.Millisecond
	var lastHeartbeat time.Time

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n.mu.Lock()
			role := n.role
			sinceContact := time.Since(n.lastContact)
			n.mu.Unlock()

			if role == Leader {
				if time.Since(lastHeartbeat) >= heartbeatInterval {
					lastHeartbeat = time.Now()
					n.SendHeartbeats(sendAppend)
				}
				continue
			}

			if sinceContact >= electionTimeout {
				n.mu.Lock()
				n.lastContact = time.Now()
				n.mu.Unlock()
				electionTimeout = randomElectionTimeout()
				if n.StartElection(sendVote) {
					lastHeartbeat = time.Now()
					n.SendHeartbeats(sendAppend)
				}
			}
		}
	}
}

func (n *Node) SendHeartbeats(sendAppend func(peerID string, args rpc.AppendEntriesArgs) (rpc.AppendEntriesReply, bool)) {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}
	term := n.currentTerm
	id := n.id
	commitIdx := n.commitIndex
	lastIdx := uint64(len(n.log) - 1)
	peers := append([]string(nil), n.peers...)
	n.mu.Unlock()

	for _, peer := range peers {
		n.mu.Lock()
		nextIdx := n.nextIndex[peer]
		if nextIdx == 0 {
			nextIdx = lastIdx + 1
			n.nextIndex[peer] = nextIdx
		}
		prevIdx := nextIdx - 1
		prevTerm := n.log[prevIdx].Term
		var entries []rpc.LogEntry
		if nextIdx <= lastIdx {
			entries = append([]rpc.LogEntry(nil), n.log[nextIdx:]...)
		}
		n.mu.Unlock()

		reply, ok := sendAppend(peer, rpc.AppendEntriesArgs{
			Term:         term,
			LeaderID:     id,
			PrevLogIndex: prevIdx,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: commitIdx,
		})
		if !ok {
			continue
		}
		if reply.Term > term {
			n.ResetToFollower(reply.Term)
			return
		}
		n.mu.Lock()
		if reply.Success {
			n.nextIndex[peer] = lastIdx + 1
			n.matchIndex[peer] = lastIdx
		} else if n.nextIndex[peer] > 1 {
			n.nextIndex[peer]--
		}
		n.mu.Unlock()
	}
}

type Cluster struct {
	nodes []*Node
	byID  map[string]*Node
}

func NewCluster(ids ...string) *Cluster {
	cluster := &Cluster{
		nodes: make([]*Node, 0, len(ids)),
		byID:  make(map[string]*Node, len(ids)),
	}
	for _, id := range ids {
		var peers []string
		for _, other := range ids {
			if other != id {
				peers = append(peers, other)
			}
		}
		node := NewNode(id, peers...)
		cluster.nodes = append(cluster.nodes, node)
		cluster.byID[id] = node
	}
	return cluster
}

func (c *Cluster) Nodes() []*Node { return c.nodes }

func (c *Cluster) ElectLeader() *Node {
	if len(c.nodes) == 0 {
		return nil
	}
	candidate := c.nodes[0]
	won := candidate.StartElection(func(peerID string, args rpc.RequestVoteArgs) (rpc.RequestVoteReply, bool) {
		peer, ok := c.byID[peerID]
		if !ok {
			return rpc.RequestVoteReply{}, false
		}
		return peer.HandleRequestVote(args), true
	})
	if won {
		candidate.SendHeartbeats(func(peerID string, args rpc.AppendEntriesArgs) (rpc.AppendEntriesReply, bool) {
			peer, ok := c.byID[peerID]
			if !ok {
				return rpc.AppendEntriesReply{}, false
			}
			return peer.HandleAppendEntries(args), true
		})
		return candidate
	}
	return nil
}
