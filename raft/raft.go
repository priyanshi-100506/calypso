package raft

import (
	"sync"
	"time"

	"calypso/rpc"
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
}

func NewNode(id string, peers ...string) *Node {
	return &Node{
		id:          id,
		role:        Follower,
		peers:       peers,
		lastContact: time.Now(),
	}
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

func (n *Node) BecomeCandidate() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.role = Candidate
	n.currentTerm++
	n.votedFor = n.id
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
	}

	if n.votedFor == "" || n.votedFor == args.CandidateID {
		n.votedFor = args.CandidateID
		n.lastContact = time.Now()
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
		n.currentTerm = args.Term
		n.role = Follower
		n.votedFor = ""
	}

	n.lastContact = time.Now()
	return rpc.AppendEntriesReply{Term: n.currentTerm, Success: true}
}

func (n *Node) StartElection(sendVote func(peerID string, args rpc.RequestVoteArgs) (rpc.RequestVoteReply, bool)) bool {
	n.mu.Lock()
	n.role = Candidate
	n.currentTerm++
	n.votedFor = n.id
	term := n.currentTerm
	id := n.id
	peers := append([]string(nil), n.peers...)
	n.mu.Unlock()

	votes := 1
	majority := (len(peers)+1)/2 + 1

	for _, peer := range peers {
		reply, ok := sendVote(peer, rpc.RequestVoteArgs{
			Term:        term,
			CandidateID: id,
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

func (n *Node) SendHeartbeats(sendAppend func(peerID string, args rpc.AppendEntriesArgs) (rpc.AppendEntriesReply, bool)) {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}
	term := n.currentTerm
	id := n.id
	peers := append([]string(nil), n.peers...)
	n.mu.Unlock()

	for _, peer := range peers {
		reply, ok := sendAppend(peer, rpc.AppendEntriesArgs{
			Term:     term,
			LeaderID: id,
		})
		if ok && reply.Term > term {
			n.ResetToFollower(reply.Term)
			return
		}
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
