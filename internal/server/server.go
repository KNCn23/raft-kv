// Package server runs one node of the cluster as a real process: it gives the
// replica a clock and a network. Clients and other nodes use the same HTTP
// port.
//
//	GET    /kv?key=K   the value, or 404
//	PUT    /kv?key=K   stores the request body
//	DELETE /kv?key=K
//	GET    /status     JSON
//	POST   /raft       messages from other nodes
//
// A follower answers /kv with a redirect to the leader.
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/KNCn23/raft-kv/internal/enc"
	"github.com/KNCn23/raft-kv/internal/kv"
	"github.com/KNCn23/raft-kv/internal/raft"
	"github.com/KNCn23/raft-kv/internal/replica"
	"github.com/KNCn23/raft-kv/internal/wal"
)

const (
	// Headers of the client protocol. A client that repeats a write with the
	// same ID and sequence number has it applied only once.
	HeaderClient = "X-Raft-Client"
	HeaderSeq    = "X-Raft-Seq"
	// HeaderExisted is on every completed operation: did the key exist before?
	HeaderExisted = "X-Raft-Existed"
	// HeaderLeader is the leader's address, on a redirect.
	HeaderLeader = "X-Raft-Leader"

	MaxKey   = 4 << 10
	MaxValue = 1 << 20

	tick           = 20 * time.Millisecond
	electionTicks  = 25 // 0.5 to 1 second
	heartbeatTicks = 5
	requestTimeout = 3 * time.Second

	maxBatch       = 256     // events handled before one sync of the log
	maxPeerBatch   = 1 << 20 // bytes after which a request to a peer is sent
	maxPeerRequest = 16 << 20

	// A request to a peer fails after a second, plus the time that its size
	// takes at this many bytes per second.
	slowestLink = 128 << 10
	raftType    = "application/x-raft-messages"
)

// Status is what GET /status returns.
type Status struct {
	ID      uint64 `json:"id"`
	Role    string `json:"role"`
	Term    uint64 `json:"term"`
	Leader  uint64 `json:"leader"`
	Entries uint64 `json:"entries"`
	Commit  uint64 `json:"commit"`
	Applied uint64 `json:"applied"`
	Keys    int    `json:"keys"`
}

type Config struct {
	Nodes  []string // host:port of every node; node i+1 is Nodes[i]
	ID     uint64
	Dir    string
	Logger *log.Logger
}

type Server struct {
	cfg     Config
	events  chan func()
	done    chan struct{}
	replica *replica.Replica
	waiting map[uint64]chan replica.Reply
	tag     uint64
	peers   map[uint64]*peer
}

// peer has two connections. Heartbeats and votes do not have to wait behind
// large values, which would look as if the leader had died.
type peer struct {
	control chan outgoing
	entries chan outgoing
}

type outgoing struct {
	raft.Message
	since time.Time // when it was queued
}

// repeats reports whether two messages carry the same entries.
func (m outgoing) repeats(other outgoing) bool {
	return len(m.Entries) > 0 && len(m.Entries) == len(other.Entries) &&
		m.Term == other.Term && m.Index == other.Index
}

// Run serves until ctx is cancelled or the log cannot be written any more.
func Run(ctx context.Context, cfg Config) error {
	if cfg.ID == 0 || cfg.ID > uint64(len(cfg.Nodes)) {
		return fmt.Errorf("node %d is not one of the %d nodes", cfg.ID, len(cfg.Nodes))
	}
	// Taking the port first keeps a second process away from the log file.
	listener, err := net.Listen("tcp", cfg.Nodes[cfg.ID-1])
	if err != nil {
		return err
	}
	defer listener.Close()
	file, state, entries, err := wal.OpenDir(cfg.Dir, cfg.ID)
	if err != nil {
		return err
	}
	defer file.Close()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s := &Server{
		cfg:     cfg,
		events:  make(chan func(), maxBatch),
		done:    make(chan struct{}),
		waiting: map[uint64]chan replica.Reply{},
		peers:   map[uint64]*peer{},
	}
	var ids []uint64
	for i := range cfg.Nodes {
		id := uint64(i + 1)
		ids = append(ids, id)
		if id != cfg.ID {
			// Raft repeats entries that are not answered soon. While a slow
			// transfer is running, there is no room for more than one repetition.
			p := &peer{make(chan outgoing, 1024), make(chan outgoing, 1)}
			s.peers[id] = p
			go s.sendTo(ctx, id, p.control, true)
			go s.sendTo(ctx, id, p.entries, false)
		}
	}
	s.replica = replica.New(raft.Config{
		ID: cfg.ID, Peers: ids,
		ElectionTicks: electionTicks, HeartbeatTicks: heartbeatTicks,
		MaxEntries: 512, MaxBytes: 1 << 20,
		Rand: rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
	}, file, state, entries)
	if file.Dropped > 0 {
		cfg.Logger.Printf("dropped %d damaged bytes at the end of the log, left by a write that did not finish", file.Dropped)
	}
	cfg.Logger.Printf("listening on %s, term %d, %d log entries", listener.Addr(), state.Term, len(entries))

	web := &http.Server{Handler: s, ReadHeaderTimeout: 5 * time.Second, ErrorLog: cfg.Logger}
	defer web.Close()
	failed := make(chan error, 1)
	go func() { failed <- web.Serve(listener) }()
	return s.loop(ctx, failed)
}

// loop is the only goroutine that touches the replica.
func (s *Server) loop(ctx context.Context, failed <-chan error) error {
	defer close(s.done)
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	var term, leader uint64
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-failed:
			return err
		case <-ticker.C:
			s.replica.Tick()
		case run := <-s.events:
			run()
		}
		// Whatever else has arrived shares one sync.
	batch:
		for range maxBatch {
			select {
			case run := <-s.events:
				run()
			default:
				break batch
			}
		}
		messages, replies, err := s.replica.Flush()
		if err != nil {
			return err
		}
		for _, m := range messages {
			queue := s.peers[m.To].control
			if len(m.Entries) > 0 {
				queue = s.peers[m.To].entries
			}
			select {
			case queue <- outgoing{m, time.Now()}:
			default: // the peer is slow or down; Raft copes with lost messages
			}
		}
		for _, r := range replies {
			s.waiting[r.Tag] <- r // has room for its one reply
			delete(s.waiting, r.Tag)
		}
		if n := s.replica.Raft(); n.Leader() != leader || n.Term() != term {
			term = n.Term()
			if leader = n.Leader(); leader == s.cfg.ID {
				s.cfg.Logger.Printf("leading term %d", term)
			} else if leader != 0 {
				s.cfg.Logger.Printf("following node %d in term %d", leader, term)
			}
		}
	}
}

// do runs f in the loop. It reports false if the server is shutting down.
func (s *Server) do(ctx context.Context, f func()) bool {
	select {
	case s.events <- f:
		return true
	case <-ctx.Done():
	case <-s.done:
	}
	return false
}

func (s *Server) sendTo(ctx context.Context, id uint64, queue <-chan outgoing, report bool) {
	client := &http.Client{
		Transport: &http.Transport{
			DialContext:     (&net.Dialer{Timeout: 300 * time.Millisecond}).DialContext,
			IdleConnTimeout: time.Minute,
		},
	}
	defer client.CloseIdleConnections()
	url := "http://" + s.cfg.Nodes[id-1] + "/raft"
	reachable := true
	var last outgoing // delivered successfully
	var delivered time.Time
	for {
		var b []byte
		var sent outgoing
		select {
		case <-ctx.Done():
			return
		case sent = <-queue:
			if sent.repeats(last) && sent.since.Before(delivered) {
				continue // Raft got impatient during a slow transfer
			}
			b = raft.AppendMessage(nil, sent.Message)
		}
		for more := true; more && len(b) < maxPeerBatch; {
			select {
			case sent = <-queue:
				b = raft.AppendMessage(b, sent.Message)
			default:
				more = false
			}
		}
		timeout := time.Second + time.Duration(len(b))*time.Second/slowestLink
		post, cancel := context.WithTimeout(ctx, timeout)
		req, err := http.NewRequestWithContext(post, http.MethodPost, url, bytes.NewReader(b))
		if err != nil {
			cancel()
			s.cfg.Logger.Print(err)
			return
		}
		req.Header.Set("Content-Type", raftType)
		resp, err := client.Do(req)
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusNoContent {
				err = errors.New(resp.Status)
			}
		}
		cancel()
		if err == nil {
			last, delivered = sent, time.Now()
		}
		if report && (err == nil) != reachable && ctx.Err() == nil {
			reachable = err == nil
			if reachable {
				s.cfg.Logger.Printf("node %d is reachable again", id)
			} else {
				s.cfg.Logger.Printf("node %d is not reachable", id)
			}
		}
	}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/kv":
		s.serveKV(w, r)
	case "/status":
		s.serveStatus(w, r)
	case "/raft":
		s.serveRaft(w, r)
	default:
		http.Error(w, "unknown path", http.StatusNotFound)
	}
}

func (s *Server) serveRaft(w http.ResponseWriter, r *http.Request) {
	// The content type also keeps out web pages, which cannot send it
	// across origins.
	if r.Method != http.MethodPost || r.Header.Get("Content-Type") != raftType {
		http.Error(w, "for other nodes only", http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxPeerRequest))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var messages []raft.Message
	reader := enc.Reader{B: body}
	for len(reader.B) > 0 && reader.Err == nil {
		messages = append(messages, raft.ReadMessage(&reader))
	}
	if reader.Err != nil {
		http.Error(w, reader.Err.Error(), http.StatusBadRequest)
		return
	}
	if s.do(r.Context(), func() {
		for _, m := range messages {
			s.replica.Step(m)
		}
	}) {
		w.WriteHeader(http.StatusNoContent)
	} else {
		http.Error(w, "shutting down", http.StatusServiceUnavailable)
	}
}

func (s *Server) serveStatus(w http.ResponseWriter, r *http.Request) {
	result := make(chan Status, 1)
	if !s.do(r.Context(), func() {
		n := s.replica.Raft()
		result <- Status{
			ID: n.ID(), Role: n.Role().String(), Term: n.Term(), Leader: n.Leader(),
			Entries: uint64(len(n.Log())), Commit: n.Commit(),
			Applied: s.replica.Applied(), Keys: len(s.replica.Store().All()),
		}
	}) {
		http.Error(w, "shutting down", http.StatusServiceUnavailable)
		return
	}
	select {
	case status := <-result:
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(status)
	case <-s.done:
		http.Error(w, "shutting down", http.StatusServiceUnavailable)
	}
}

// identity returns the client's ID and sequence number, or new ones for a
// client that does not care, such as curl.
func identity(h http.Header) (client, seq uint64, err error) {
	if h.Get(HeaderClient) == "" && h.Get(HeaderSeq) == "" {
		return rand.Uint64() | 1, 1, nil
	}
	client, err1 := strconv.ParseUint(h.Get(HeaderClient), 10, 64)
	seq, err2 := strconv.ParseUint(h.Get(HeaderSeq), 10, 64)
	if err1 != nil || err2 != nil || client == 0 || seq == 0 {
		return 0, 0, fmt.Errorf("%s and %s must be positive numbers", HeaderClient, HeaderSeq)
	}
	return client, seq, nil
}

func (s *Server) serveKV(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	if key == "" || len(key) > MaxKey {
		http.Error(w, fmt.Sprintf("the key must have 1 to %d bytes", MaxKey), http.StatusBadRequest)
		return
	}
	command := kv.Command{Key: key}
	switch r.Method {
	case http.MethodGet:
	case http.MethodPut:
		value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxValue))
		if err != nil {
			code := http.StatusBadRequest
			if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
				code = http.StatusRequestEntityTooLarge
			}
			http.Error(w, err.Error(), code)
			return
		}
		command.Op, command.Value = kv.Put, string(value)
	case http.MethodDelete:
		command.Op = kv.Delete
	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		http.Error(w, "use GET, PUT or DELETE", http.StatusMethodNotAllowed)
		return
	}
	var err error
	if command.Client, command.Seq, err = identity(r.Header); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	result := make(chan replica.Reply, 1)
	leader := make(chan uint64, 1)
	if !s.do(ctx, func() {
		leader <- s.replica.Raft().Leader()
		s.tag++
		s.waiting[s.tag] = result
		if r.Method == http.MethodGet {
			s.replica.Get(s.tag, key)
		} else {
			s.replica.Write(s.tag, command)
		}
	}) {
		http.Error(w, "no answer in time", http.StatusServiceUnavailable)
		return
	}
	select {
	case <-ctx.Done():
		http.Error(w, "no majority answered in time; a write may still take effect", http.StatusGatewayTimeout)
	case <-s.done:
		http.Error(w, "shutting down; a write may still take effect", http.StatusServiceUnavailable)
	case reply := <-result:
		s.answer(w, r, reply, <-leader)
	}
}

func (s *Server) answer(w http.ResponseWriter, r *http.Request, reply replica.Reply, leader uint64) {
	switch {
	case reply.Err == raft.ErrNotLeader && leader != 0 && leader != s.cfg.ID:
		address := s.cfg.Nodes[leader-1]
		w.Header().Set(HeaderLeader, address)
		w.Header().Set("Location", "http://"+address+r.URL.RequestURI())
		w.WriteHeader(http.StatusTemporaryRedirect)
	case reply.Err == kv.ErrOldCommand:
		http.Error(w, reply.Err.Error(), http.StatusConflict)
	case reply.Err != nil:
		http.Error(w, reply.Err.Error(), http.StatusServiceUnavailable)
	default:
		w.Header().Set(HeaderExisted, strconv.FormatBool(reply.Existed))
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !reply.Existed {
			http.Error(w, "no such key", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		io.WriteString(w, reply.Value)
	}
}
