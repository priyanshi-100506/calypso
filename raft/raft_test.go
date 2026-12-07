package raft

import (
	"context"
	"testing"
	"time"

	"calypso/rpc"
	"calypso/statemachine"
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

func TestPersistentStatePreventsDoubleVote(t *testing.T) {
	statePath := t.TempDir() + "/raft_state.json"

	n1, err := NewPersistentNode("n1", statePath, "n2", "n3")
	if err != nil {
		t.Fatalf("NewPersistentNode (1) error: %v", err)
	}
	reply := n1.HandleRequestVote(rpc.RequestVoteArgs{Term: 3, CandidateID: "n2"})
	if !reply.VoteGranted {
		t.Fatalf("expected vote granted to n2 in term 3")
	}
	_ = n1.Close()

	// Simulate crash and restart from the same statePath.
	n1Restarted, err := NewPersistentNode("n1", statePath, "n2", "n3")
	if err != nil {
		t.Fatalf("NewPersistentNode (2) error: %v", err)
	}
	defer n1Restarted.Close()
	if n1Restarted.CurrentTerm() != 3 || n1Restarted.VotedFor() != "n2" {
		t.Fatalf("expected (term=3, votedFor=n2), got (term=%d, votedFor=%q)", n1Restarted.CurrentTerm(), n1Restarted.VotedFor())
	}

	// Must reject vote for a different candidate in the same term 3.
	reply = n1Restarted.HandleRequestVote(rpc.RequestVoteArgs{Term: 3, CandidateID: "n3"})
	if reply.VoteGranted {
		t.Fatalf("expected double-vote in term 3 to be rejected after restart")
	}
}

func TestLeaderFailover(t *testing.T) {
	cluster := NewCluster("n1", "n2", "n3")
	cancels := make(map[string]context.CancelFunc)
	alive := make(map[string]bool)
	for _, n := range cluster.Nodes() {
		alive[n.ID()] = true
	}

	sendVote := func(peerID string, args rpc.RequestVoteArgs) (rpc.RequestVoteReply, bool) {
		if !alive[peerID] {
			return rpc.RequestVoteReply{}, false
		}
		return cluster.byID[peerID].HandleRequestVote(args), true
	}
	sendAppend := func(peerID string, args rpc.AppendEntriesArgs) (rpc.AppendEntriesReply, bool) {
		if !alive[peerID] {
			return rpc.AppendEntriesReply{}, false
		}
		return cluster.byID[peerID].HandleAppendEntries(args), true
	}

	for _, n := range cluster.Nodes() {
		ctx, cancel := context.WithCancel(context.Background())
		cancels[n.ID()] = cancel
		go n.Run(ctx, sendVote, sendAppend)
	}
	defer func() {
		for _, cancel := range cancels {
			cancel()
		}
	}()

	var firstLeader *Node
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range cluster.Nodes() {
			if n.Role() == Leader {
				firstLeader = n
				break
			}
		}
		if firstLeader != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if firstLeader == nil {
		t.Fatal("timed out waiting for initial leader")
	}

	// Simulate leader crash.
	firstID := firstLeader.ID()
	alive[firstID] = false
	cancels[firstID]()

	var newLeader *Node
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range cluster.Nodes() {
			if n.ID() != firstID && n.Role() == Leader {
				newLeader = n
				break
			}
		}
		if newLeader != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if newLeader == nil {
		t.Fatal("timed out waiting for new leader after failover")
	}
}

func TestLogReplicationAndCommit(t *testing.T) {
	cluster := NewCluster("n1", "n2", "n3")
	leader := cluster.ElectLeader()
	if leader == nil {
		t.Fatal("expected leader")
	}

	applied := make(map[string][]rpc.LogEntry)
	for _, n := range cluster.Nodes() {
		id := n.ID()
		n.SetOnApply(func(e rpc.LogEntry) {
			applied[id] = append(applied[id], e)
		})
	}

	sendAppend := func(peerID string, args rpc.AppendEntriesArgs) (rpc.AppendEntriesReply, bool) {
		peer, ok := cluster.byID[peerID]
		if !ok {
			return rpc.AppendEntriesReply{}, false
		}
		return peer.HandleAppendEntries(args), true
	}

	idx, ok := leader.Propose("set", "alpha", "1", sendAppend)
	if !ok || idx != 1 {
		t.Fatalf("expected Propose (1, true), got (%d, %t)", idx, ok)
	}
	if leader.CommitIndex() != 1 {
		t.Fatalf("expected leader commitIndex 1, got %d", leader.CommitIndex())
	}
	if len(applied[leader.ID()]) != 1 || applied[leader.ID()][0].Key != "alpha" {
		t.Fatalf("expected leader to apply alpha, got %+v", applied[leader.ID()])
	}

	// Send heartbeat with updated LeaderCommit so followers apply index 1.
	leader.SendHeartbeats(sendAppend)
	for _, n := range cluster.Nodes() {
		if n.CommitIndex() != 1 {
			t.Fatalf("node %s commitIndex = %d; want 1", n.ID(), n.CommitIndex())
		}
		if len(applied[n.ID()]) != 1 {
			t.Fatalf("node %s applied %d entries; want 1", n.ID(), len(applied[n.ID()]))
		}
	}
}

func TestReplicatedKVWithPartition(t *testing.T) {
	cluster := NewCluster("n1", "n2", "n3")
	leader := cluster.ElectLeader()
	if leader == nil {
		t.Fatal("expected leader")
	}

	kvs := make(map[string]*statemachine.KVStateMachine)
	for _, n := range cluster.Nodes() {
		sm := statemachine.NewKVStateMachine()
		kvs[n.ID()] = sm
		n.SetOnApply(func(e rpc.LogEntry) {
			sm.Apply(map[string]string{
				"op":    e.Op,
				"key":   e.Key,
				"value": e.Value,
			})
		})
	}

	// Partition n3 away from the cluster.
	partitioned := map[string]bool{"n3": true}
	sendAppend := func(peerID string, args rpc.AppendEntriesArgs) (rpc.AppendEntriesReply, bool) {
		if partitioned[peerID] {
			return rpc.AppendEntriesReply{}, false
		}
		return cluster.byID[peerID].HandleAppendEntries(args), true
	}

	// Majority (n1, n2) should commit and apply k1=v1.
	if _, ok := leader.Propose("set", "k1", "v1", sendAppend); !ok {
		t.Fatal("expected Propose to succeed with 2/3 majority")
	}
	leader.SendHeartbeats(sendAppend)

	if v, ok := kvs["n1"].Get("k1"); !ok || v != "v1" {
		t.Fatalf("n1 expected k1=v1, got (%q, %t)", v, ok)
	}
	if v, ok := kvs["n2"].Get("k1"); !ok || v != "v1" {
		t.Fatalf("n2 expected k1=v1, got (%q, %t)", v, ok)
	}
	if _, ok := kvs["n3"].Get("k1"); ok {
		t.Fatal("partitioned n3 should not have k1 yet")
	}

	// Heal partition and propose k2=v2; n3 should catch up on both k1 and k2.
	partitioned["n3"] = false
	if _, ok := leader.Propose("set", "k2", "v2", sendAppend); !ok {
		t.Fatal("expected Propose k2 to succeed after heal")
	}
	leader.SendHeartbeats(sendAppend)

	for _, id := range []string{"n1", "n2", "n3"} {
		for k, want := range map[string]string{"k1": "v1", "k2": "v2"} {
			if got, ok := kvs[id].Get(k); !ok || got != want {
				t.Fatalf("node %s Get(%q) = (%q, %t); want (%q, true)", id, k, got, ok, want)
			}
		}
	}
}
