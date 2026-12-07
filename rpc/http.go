package rpc

import (
	"bytes"
	"encoding/json"
	"net/http"
	"time"
)

// Handler defines the Raft RPC methods exposed over HTTP.
type Handler interface {
	HandleRequestVote(args RequestVoteArgs) RequestVoteReply
	HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply
}

// NewHTTPMux registers /raft/vote and /raft/append endpoints for a Raft node.
func NewHTTPMux(h Handler) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/raft/vote", func(w http.ResponseWriter, r *http.Request) {
		var args RequestVoteArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(h.HandleRequestVote(args))
	})
	mux.HandleFunc("/raft/append", func(w http.ResponseWriter, r *http.Request) {
		var args AppendEntriesArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(h.HandleAppendEntries(args))
	})
	return mux
}

// HTTPClient sends Raft RPCs to peer HTTP addresses.
type HTTPClient struct {
	client *http.Client
}

func NewHTTPClient() *HTTPClient {
	return &HTTPClient{client: &http.Client{Timeout: 500 * time.Millisecond}}
}

func (c *HTTPClient) RequestVote(addr string, args RequestVoteArgs) (RequestVoteReply, bool) {
	var reply RequestVoteReply
	if !c.postJSON(addr+"/raft/vote", args, &reply) {
		return RequestVoteReply{}, false
	}
	return reply, true
}

func (c *HTTPClient) AppendEntries(addr string, args AppendEntriesArgs) (AppendEntriesReply, bool) {
	var reply AppendEntriesReply
	if !c.postJSON(addr+"/raft/append", args, &reply) {
		return AppendEntriesReply{}, false
	}
	return reply, true
}

func (c *HTTPClient) postJSON(url string, reqBody, respBody interface{}) bool {
	data, err := json.Marshal(reqBody)
	if err != nil {
		return false
	}
	resp, err := c.client.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	return json.NewDecoder(resp.Body).Decode(respBody) == nil
}
