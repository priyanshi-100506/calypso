package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"strings"
	"syscall"

	"calypso/raft"
	"calypso/rpc"
	"calypso/statemachine"
)

func main() {
	id := flag.String("id", "n1", "node ID")
	addr := flag.String("addr", ":8001", "listen address")
	peersFlag := flag.String("peers", "", "comma-separated peer base URLs (e.g. http://localhost:8002,http://localhost:8003)")
	statePath := flag.String("state", "raft_state.json", "path to persistent raft state")
	flag.Parse()

	var peers []string
	if *peersFlag != "" {
		peers = strings.Split(*peersFlag, ",")
	}

	sm := statemachine.NewKVStateMachine()
	rn, err := raft.NewPersistentNode(*id, *statePath, peers...)
	if err != nil {
		log.Fatalf("init raft node: %v", err)
	}
	defer rn.Close()

	rn.SetOnApply(func(e rpc.LogEntry) {
		sm.Apply(map[string]string{
			"op":    e.Op,
			"key":   e.Key,
			"value": e.Value,
		})
	})

	client := rpc.NewHTTPClient()
	sendVote := func(peer string, args rpc.RequestVoteArgs) (rpc.RequestVoteReply, bool) {
		return client.RequestVote(peer, args)
	}
	sendAppend := func(peer string, args rpc.AppendEntriesArgs) (rpc.AppendEntriesReply, bool) {
		return client.AppendEntries(peer, args)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go rn.Run(ctx, sendVote, sendAppend)

	mux := rpc.NewHTTPMux(rn)
	mux.HandleFunc("/kv/put", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		idx, ok := rn.Propose("set", req.Key, req.Value, sendAppend)
		if !ok {
			http.Error(w, "not leader or quorum unavailable", http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"ok": true, "index": idx})
	})
	mux.HandleFunc("/kv/get", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		if _, ok := rn.ReadIndex(sendAppend); !ok {
			http.Error(w, "not leader or quorum unavailable", http.StatusServiceUnavailable)
			return
		}
		val, found := sm.Get(key)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"found": found, "value": val})
	})

	srv := &http.Server{Addr: *addr, Handler: mux}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()

	log.Printf("CALYPSO node %s listening on %s", *id, *addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("server error: %v", err)
	}
}
