package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	"calypso/raft"
	"calypso/rpc"
	"calypso/statemachine"
)

func main() {
	ids := []string{"n1", "n2", "n3"}
	nodes := make(map[string]*raft.Node, len(ids))
	kvs := make(map[string]*statemachine.KVStateMachine, len(ids))
	for _, id := range ids {
		var peers []string
		for _, other := range ids {
			if other != id {
				peers = append(peers, other)
			}
		}
		n := raft.NewNode(id, peers...)
		sm := statemachine.NewKVStateMachine()
		n.SetOnApply(func(e rpc.LogEntry) {
			sm.Apply(map[string]string{"op": e.Op, "key": e.Key, "value": e.Value})
		})
		nodes[id] = n
		kvs[id] = sm
	}

	var mu sync.RWMutex
	partitioned := make(map[string]bool)

	sendVote := func(peerID string, args rpc.RequestVoteArgs) (rpc.RequestVoteReply, bool) {
		mu.RLock()
		down := partitioned[peerID]
		mu.RUnlock()
		if down {
			return rpc.RequestVoteReply{}, false
		}
		return nodes[peerID].HandleRequestVote(args), true
	}
	sendAppend := func(peerID string, args rpc.AppendEntriesArgs) (rpc.AppendEntriesReply, bool) {
		mu.RLock()
		down := partitioned[peerID]
		mu.RUnlock()
		if down {
			return rpc.AppendEntriesReply{}, false
		}
		return nodes[peerID].HandleAppendEntries(args), true
	}

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	for _, n := range nodes {
		go n.Run(ctx, sendVote, sendAppend)
	}

	committed := make(map[string]string)
	for round := 0; round < 20; round++ {
		time.Sleep(150 * time.Millisecond)

		// Randomly partition or heal one node.
		target := ids[rand.Intn(len(ids))]
		mu.Lock()
		partitioned[target] = round%3 == 1
		mu.Unlock()

		var leader *raft.Node
		for _, n := range nodes {
			mu.RLock()
			down := partitioned[n.ID()]
			mu.RUnlock()
			if !down && n.Role() == raft.Leader {
				leader = n
				break
			}
		}
		if leader == nil {
			continue
		}

		key := fmt.Sprintf("k%d", round%5)
		val := fmt.Sprintf("v%d", round)
		if _, ok := leader.Propose("set", key, val, sendAppend); ok {
			committed[key] = val
		}
	}

	// Heal all partitions and verify linearizable reads on leader.
	mu.Lock()
	for _, id := range ids {
		partitioned[id] = false
	}
	mu.Unlock()
	time.Sleep(300 * time.Millisecond)

	var leader *raft.Node
	for _, n := range nodes {
		if n.Role() == raft.Leader {
			leader = n
			break
		}
	}
	if leader == nil {
		log.Fatal("chaos check failed: no leader after healing")
	}
	// Commit a barrier entry in the current term so any prior-term entries are committed.
	leader.Propose("set", "__sync", "1", sendAppend)
	if _, ok := leader.ReadIndex(sendAppend); !ok {
		log.Fatal("chaos check failed: ReadIndex failed on leader")
	}
	for k, want := range committed {
		if got, ok := kvs[leader.ID()].Get(k); !ok || got != want {
			log.Fatalf("linearizability violation for %s: got (%q, %t), want (%q, true)", k, got, ok, want)
		}
	}
	fmt.Printf("Chaos check passed: %d committed keys verified on leader %s\n", len(committed), leader.ID())
}
