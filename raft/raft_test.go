package raft

import (
	"testing"

	"calypso/rpc"
)

func TestClusterElectsSingleLeader(t *testing.T) {
	cluster := NewCluster("n1", "n2", "n3")
	leader := cluster.ElectLeader()
	if leader == nil {
		t.Fatal("expected a leader to be elected")
	}
	if leader.Role() != Leader {
		t.Fatalf("expected leader role, got %s", leader.Role())
	}
	if leader.CurrentTerm() != 1 {
		t.Fatalf("expected term 1, got %d", leader.CurrentTerm())
	}

	leaders := 0
	for _, n := range cluster.Nodes() {
		if n.Role() == Leader {
			leaders++
		}
	}
	if leaders != 1 {
		t.Fatalf("expected 1 leader, got %d", leaders)
	}
}

func TestRequestVoteRules(t *testing.T) {
	n := NewNode("n1", "n2", "n3")

	// Grant vote for term 1 to n2.
	reply := n.HandleRequestVote(rpc.RequestVoteArgs{Term: 1, CandidateID: "n2"})
	if !reply.VoteGranted || reply.Term != 1 {
		t.Fatalf("expected vote granted in term 1, got %+v", reply)
	}

	// Reject vote for different candidate in same term 1.
	reply = n.HandleRequestVote(rpc.RequestVoteArgs{Term: 1, CandidateID: "n3"})
	if reply.VoteGranted {
		t.Fatalf("expected vote rejected for n3 in same term, got %+v", reply)
	}

	// Reject stale term 0.
	reply = n.HandleRequestVote(rpc.RequestVoteArgs{Term: 0, CandidateID: "n3"})
	if reply.VoteGranted || reply.Term != 1 {
		t.Fatalf("expected stale term rejected, got %+v", reply)
	}

	// Step down and grant vote on higher term 2.
	n.BecomeLeader()
	reply = n.HandleRequestVote(rpc.RequestVoteArgs{Term: 2, CandidateID: "n3"})
	if !reply.VoteGranted || reply.Term != 2 || n.Role() != Follower {
		t.Fatalf("expected step down and vote granted in term 2, got %+v, role=%s", reply, n.Role())
	}
}

func TestAppendEntriesHeartbeat(t *testing.T) {
	n := NewNode("n1", "n2", "n3")
	n.BecomeCandidate() // term 1

	// Stale term 0 rejected.
	reply := n.HandleAppendEntries(rpc.AppendEntriesArgs{Term: 0, LeaderID: "n2"})
	if reply.Success || reply.Term != 1 {
		t.Fatalf("expected stale heartbeat rejected, got %+v", reply)
	}

	// Valid term 1 steps candidate down to follower.
	reply = n.HandleAppendEntries(rpc.AppendEntriesArgs{Term: 1, LeaderID: "n2"})
	if !reply.Success || n.Role() != Follower {
		t.Fatalf("expected heartbeat accepted and step down, got %+v, role=%s", reply, n.Role())
	}
}
