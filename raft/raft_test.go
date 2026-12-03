package raft

import "testing"

func TestClusterElection(t *testing.T) {
	cluster := NewCluster("n1", "n2", "n3")
	leader := cluster.ElectLeader()
	if leader == nil {
		t.Fatal("expected a leader to be elected")
	}

	if leader.ID() == "" {
		t.Fatal("leader ID should not be empty")
	}

	var leaderCount int
	for _, node := range cluster.Nodes() {
		if node.Role() == Leader {
			leaderCount++
		}
	}

	if leaderCount != 1 {
		t.Fatalf("expected exactly one leader, got %d", leaderCount)
	}
}
