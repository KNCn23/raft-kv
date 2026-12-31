package client

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/KNCn23/raft-kv/internal/server"
)

// Nodes 1 and 2 are cut off from the rest. Node 1 still believes to lead and
// node 2 believes it. The client has to get past them to node 3.
func TestLeavesTheMinority(t *testing.T) {
	var nodes []string
	for _, handler := range []http.HandlerFunc{
		func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body) // or the server does not notice that the client leaves
			<-r.Context().Done()
		},
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set(server.HeaderLeader, nodes[0])
			w.WriteHeader(http.StatusTemporaryRedirect)
		},
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set(server.HeaderExisted, "true")
			w.WriteHeader(http.StatusNoContent)
		},
	} {
		s := httptest.NewServer(handler)
		defer s.Close()
		nodes = append(nodes, strings.TrimPrefix(s.URL, "http://"))
	}
	for start := range nodes {
		c := New(nodes)
		c.target = start
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		if _, err := c.Put(ctx, "k", "v"); err != nil {
			t.Errorf("starting at node %d: %v", start+1, err)
		}
		cancel()
	}
}
