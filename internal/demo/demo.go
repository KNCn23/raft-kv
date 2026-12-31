// Package demo is the cluster behind the page in web/. It runs the same
// replica code as the server, but on a slow virtual clock and a network whose
// messages can be watched.
package demo

import (
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"slices"

	"github.com/KNCn23/raft-kv/internal/kv"
	"github.com/KNCn23/raft-kv/internal/raft"
	"github.com/KNCn23/raft-kv/internal/replica"
	"github.com/KNCn23/raft-kv/internal/wal"
)

// Times are in milliseconds of the virtual clock. They keep the proportions of
// a real cluster, only slower.
const (
	tick           = 100
	heartbeatTicks = 12
	electionTicks  = 30
	minLatency     = 380
	maxLatency     = 560

	clientTimeout = 4000
	clientPause   = 300
	maxQueue      = 20
)

// Message is one that is on its way.
type Message struct {
	ID      int     `json:"id"`
	Type    string  `json:"type"` // vote?, vote!, append?, append!
	From    int     `json:"from"`
	To      int     `json:"to"`
	Entries int     `json:"entries"`
	Reject  bool    `json:"reject"`
	Lost    bool    `json:"lost"` // it will not arrive
	Sent    float64 `json:"sent"`
	Arrives float64 `json:"arrives"`

	message raft.Message
}

// Entry is a log entry the way the page shows it.
type Entry struct {
	Term  uint64 `json:"term"`
	Op    string `json:"op"` // put, delete, or "" for the first entry of a leader
	Key   string `json:"key"`
	Value string `json:"value"`
	Safe  bool   `json:"safe"` // committed somewhere, so it can never change
}

type Node struct {
	ID     int               `json:"id"`
	Up     bool              `json:"up"`
	Away   bool              `json:"away"` // on the other side of the split
	Role   string            `json:"role"`
	Term   uint64            `json:"term"`
	Commit uint64            `json:"commit"`
	Log    []Entry           `json:"log"`
	Data   map[string]string `json:"data"`
}

// Event is something worth telling. Its text is up to the page.
type Event struct {
	At    float64 `json:"at"`
	Kind  string  `json:"kind"`
	Node  int     `json:"node,omitempty"`
	Term  uint64  `json:"term,omitempty"`
	Count int     `json:"count,omitempty"`
	Key   string  `json:"key,omitempty"`
	Value string  `json:"value,omitempty"`
}

// Request is what the user has asked for.
type Request struct {
	Op    string `json:"op"` // put, get, delete
	Key   string `json:"key"`
	Value string `json:"value"`
	Node  int    `json:"node"` // the node that is being asked
}

// State is everything that changes only now and then.
type State struct {
	Nodes   []Node   `json:"nodes"`
	Events  []Event  `json:"events"` // since the last State
	Request *Request `json:"request"`
	Waiting int      `json:"waiting"` // requests after this one
}

// Frame is what an animation needs all the time.
type Frame struct {
	Now      float64   `json:"now"`
	Version  int       `json:"version"` // changes when State has something new
	Timers   []float64 `json:"timers"`  // 0 to 1, when a node starts an election
	Messages []Message `json:"messages"`
}

// memory is a file that survives a crash of its node.
type memory struct{ b []byte }

func (m *memory) ReadAt(p []byte, off int64) (int, error) {
	n := copy(p, m.b[min(off, int64(len(m.b))):])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (m *memory) WriteAt(p []byte, off int64) (int, error) {
	if end := int(off) + len(p); end > len(m.b) {
		m.b = append(m.b, make([]byte, end-len(m.b))...)
	}
	return copy(m.b[off:], p), nil
}

func (m *memory) Truncate(size int64) error { m.b = m.b[:size]; return nil }
func (m *memory) Sync() error               { return nil }
func (m *memory) Close() error              { return nil }

type node struct {
	id      int
	away    bool
	disk    *memory
	replica *replica.Replica // nil while the node is down
	next    float64          // tick

	// What the page has been told.
	log    []uint64 // terms
	commit uint64
	role   raft.Role
	term   uint64
}

// World is the cluster with its network and its one client.
type World struct {
	rand     *rand.Rand
	now      float64
	version  int
	nodes    []*node
	messages []Message
	sent     int
	events   []Event
	safe     []uint64 // terms of the committed entries

	client  uint64
	seq     uint64
	queue   []Request
	tag     uint64 // of the current attempt, 0 while there is none
	wake    float64
	target  int
	silent  int // the node that has just not answered, or -1
	replies []replica.Reply
}

// New starts a cluster. The same seed and the same calls give the same run.
func New(size int, seed uint64) *World {
	w := &World{rand: rand.New(rand.NewPCG(seed, 0)), silent: -1}
	w.client = w.rand.Uint64() | 1
	for i := range size {
		w.nodes = append(w.nodes, &node{id: i + 1, disk: &memory{}})
	}
	for _, n := range w.nodes {
		w.start(n)
	}
	return w
}

func (w *World) tell(e Event) {
	e.At = w.now
	w.events = append(w.events, e)
	w.version++
}

func (w *World) start(n *node) {
	log, state, entries, err := wal.Open(n.disk, int64(len(n.disk.b)), uint64(n.id))
	if err != nil {
		panic(err)
	}
	var peers []uint64
	for i := range w.nodes {
		peers = append(peers, uint64(i+1))
	}
	n.replica = replica.New(raft.Config{
		ID: uint64(n.id), Peers: peers,
		ElectionTicks: electionTicks, HeartbeatTicks: heartbeatTicks,
		MaxEntries: 8, MaxBytes: 1 << 20, Rand: w.rand,
	}, log, state, entries)
	n.next = w.now + w.rand.Float64()*tick
	n.commit, n.role, n.term = 0, raft.Follower, state.Term
}

func (w *World) node(id int) *node {
	if id < 1 || id > len(w.nodes) {
		return nil
	}
	return w.nodes[id-1]
}

// Crash kills a node. Only its log file is left.
func (w *World) Crash(id int) {
	n := w.node(id)
	if n == nil || n.replica == nil {
		return
	}
	n.replica = nil
	if w.target == id-1 {
		w.tag = 0 // the connection is gone
		w.wake = min(w.wake, w.now+clientPause)
	}
	w.tell(Event{Kind: "crash", Node: id})
}

func (w *World) Restart(id int) {
	n := w.node(id)
	if n == nil || n.replica != nil {
		return
	}
	w.start(n)
	w.tell(Event{Kind: "restart", Node: id, Count: len(n.replica.Raft().Log())})
}

// SetAway moves a node to one of the two sides of a split network. Nodes on
// the same side still reach each other.
func (w *World) SetAway(id int, away bool) {
	n := w.node(id)
	if n == nil || n.away == away {
		return
	}
	n.away = away
	for i := range w.messages {
		m := &w.messages[i]
		m.Lost = m.Lost || w.node(m.From).away != w.node(m.To).away
	}
	kind := "back"
	if away {
		kind = "away"
	}
	w.tell(Event{Kind: kind, Node: id})
}

// Leader returns the leader of the newest term that is up, or 0.
func (w *World) Leader() int {
	leader, term := 0, uint64(0)
	for _, n := range w.nodes {
		if n.replica != nil && n.replica.Raft().Role() == raft.Leader && n.replica.Raft().Term() > term {
			leader, term = n.id, n.replica.Raft().Term()
		}
	}
	return leader
}

// Ask queues a request of the client: op is put, get or delete. It reports
// false if there are too many already.
func (w *World) Ask(op, key, value string) bool {
	if len(w.queue) >= maxQueue || key == "" {
		return false
	}
	w.queue = append(w.queue, Request{Op: op, Key: key, Value: value})
	if len(w.queue) == 1 {
		w.begin()
	}
	w.version++
	return true
}

func (w *World) begin() {
	if len(w.queue) == 0 {
		return
	}
	if w.queue[0].Op != "get" {
		w.seq++
	}
	w.tag = 0
	w.wake = w.now
}

// Advance lets time pass.
func (w *World) Advance(ms float64) {
	end := w.now + ms
	for {
		at, run := math.Inf(1), func() {}
		for _, n := range w.nodes {
			if n.replica != nil && n.next < at {
				at, run = n.next, func() {
					n.next += tick
					n.replica.Tick()
					w.flush(n)
				}
			}
		}
		for i, m := range w.messages {
			if m.Arrives < at {
				at, run = m.Arrives, func() { w.arrive(i) }
			}
		}
		if len(w.queue) > 0 && w.wake < at {
			at, run = w.wake, w.try
		}
		if at > end {
			break
		}
		w.now = max(w.now, at)
		run()
	}
	w.now = end
}

func (w *World) arrive(i int) {
	m := w.messages[i]
	w.messages = slices.Delete(w.messages, i, i+1)
	n := w.node(m.To)
	if m.Lost || n.replica == nil {
		return
	}
	n.replica.Step(m.message)
	w.flush(n)
}

func (w *World) flush(n *node) {
	messages, replies, err := n.replica.Flush()
	if err != nil {
		panic(err)
	}
	w.observe(n)
	for _, m := range messages {
		to := w.node(int(m.To))
		w.sent++
		w.messages = append(w.messages, Message{
			ID: w.sent, Type: m.Type.String(), From: n.id, To: to.id,
			Entries: len(m.Entries), Reject: m.Reject,
			Lost: n.away != to.away,
			Sent: w.now, Arrives: w.now + minLatency + w.rand.Float64()*(maxLatency-minLatency),
			message: m,
		})
	}
	for _, r := range replies {
		if r.Tag == w.tag && w.tag != 0 {
			w.answer(n, r)
		}
	}
}

// observe turns changes of a node into events.
func (w *World) observe(n *node) {
	r := n.replica.Raft()
	log := r.Log()
	for i, term := range n.log {
		if i >= len(log) || log[i].Term != term {
			w.tell(Event{Kind: "replaced", Node: n.id, Count: len(n.log) - i})
			break
		}
	}
	if len(log) != len(n.log) || r.Commit() != n.commit || r.Role() != n.role || r.Term() != n.term {
		w.version++
	}
	n.log = n.log[:0]
	for _, e := range log {
		n.log = append(n.log, e.Term)
	}
	switch {
	case r.Role() == raft.Candidate && (n.role != raft.Candidate || n.term != r.Term()):
		w.tell(Event{Kind: "candidate", Node: n.id, Term: r.Term()})
	case r.Role() == raft.Leader && n.role != raft.Leader:
		w.tell(Event{Kind: "leader", Node: n.id, Term: r.Term()})
	case n.role == raft.Leader && r.Role() != raft.Leader:
		w.tell(Event{Kind: "stepdown", Node: n.id, Term: n.term})
	}
	for i := len(w.safe); i < int(r.Commit()); i++ {
		w.safe = append(w.safe, log[i].Term)
	}
	n.commit, n.role, n.term = r.Commit(), r.Role(), r.Term()
}

// try is the client's next step: ask a node, or give up on the one it asked.
func (w *World) try() {
	if w.tag != 0 {
		w.silent = w.target
		w.target = (w.target + 1) % len(w.nodes)
	}
	w.tag = 0
	n := w.nodes[w.target]
	request := &w.queue[0]
	request.Node = n.id
	w.version++
	if n.replica == nil {
		w.silent = w.target
		w.target = (w.target + 1) % len(w.nodes)
		w.wake = w.now + clientPause
		return
	}
	w.sent++
	w.tag = uint64(w.sent)
	w.wake = w.now + clientTimeout
	command := kv.Command{Op: kv.Put, Client: w.client, Seq: w.seq, Key: request.Key, Value: request.Value}
	switch request.Op {
	case "get":
		n.replica.Get(w.tag, request.Key)
	case "delete":
		command.Op, command.Value = kv.Delete, ""
		n.replica.Write(w.tag, command)
	default:
		n.replica.Write(w.tag, command)
	}
	w.flush(n)
}

func (w *World) answer(n *node, r replica.Reply) {
	w.tag = 0
	silent := w.silent
	w.silent = -1
	if r.Err != nil {
		w.target = (w.target + 1) % len(w.nodes)
		if leader := int(n.replica.Raft().Leader()); r.Err == raft.ErrNotLeader && leader != 0 && leader-1 != silent {
			w.target = leader - 1
		}
		w.wake = w.now + clientPause
		return
	}
	request := w.queue[0]
	e := Event{Kind: request.Op, Node: n.id, Key: request.Key, Value: request.Value}
	if request.Op == "get" {
		e.Value = r.Value
	}
	if !r.Existed && request.Op != "put" {
		e.Kind += "-missing"
	}
	w.tell(e)
	w.queue = w.queue[1:]
	w.begin()
}

// State returns the current state and the events since the last call.
func (w *World) State() State {
	s := State{Events: w.events}
	w.events = nil
	if len(w.queue) > 0 {
		request := w.queue[0]
		s.Request, s.Waiting = &request, len(w.queue)-1
	}
	for _, n := range w.nodes {
		view := Node{ID: n.id, Away: n.away, Log: []Entry{}, Data: map[string]string{}}
		var log []raft.Entry
		if n.replica != nil {
			r := n.replica.Raft()
			view.Up, view.Role, view.Term, view.Commit = true, r.Role().String(), r.Term(), r.Commit()
			view.Data = n.replica.Store().All()
			log = r.Log()
		} else { // what is on disk is all there is
			_, state, entries, err := wal.Open(&memory{slices.Clone(n.disk.b)}, int64(len(n.disk.b)), uint64(n.id))
			if err != nil {
				panic(err)
			}
			view.Role, view.Term, log = "down", state.Term, entries
		}
		for i, e := range log {
			shown := Entry{Term: e.Term, Safe: i < len(w.safe) && w.safe[i] == e.Term}
			if len(e.Data) > 0 {
				c, err := kv.Decode(e.Data)
				if err != nil {
					panic(fmt.Sprintf("entry %d: %v", e.Index, err))
				}
				shown.Op, shown.Key, shown.Value = "put", c.Key, c.Value
				if c.Op == kv.Delete {
					shown.Op = "delete"
				}
			}
			view.Log = append(view.Log, shown)
		}
		s.Nodes = append(s.Nodes, view)
	}
	return s
}

func (w *World) Frame() Frame {
	f := Frame{Now: w.now, Version: w.version, Messages: w.messages}
	if f.Messages == nil {
		f.Messages = []Message{}
	}
	for _, n := range w.nodes {
		timer := 0.0
		if n.replica != nil && n.replica.Raft().Role() != raft.Leader {
			elapsed, timeout := n.replica.Raft().Timer()
			timer = min(1, (float64(elapsed)+1-(n.next-w.now)/tick)/float64(timeout))
		}
		f.Timers = append(f.Timers, max(0, timer))
	}
	return f
}
