// Package sim runs a whole cluster, its network, disks and clients inside one
// goroutine with a virtual clock. All chance comes from one seed, so a failure
// can be replayed exactly.
package sim

import (
	"container/heap"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"

	"github.com/KNCn23/raft-kv/internal/enc"
	"github.com/KNCn23/raft-kv/internal/kv"
	"github.com/KNCn23/raft-kv/internal/linear"
	"github.com/KNCn23/raft-kv/internal/raft"
	"github.com/KNCn23/raft-kv/internal/replica"
	"github.com/KNCn23/raft-kv/internal/wal"
)

const (
	tick         = 10    // time units per tick of a node with an exact clock
	faultTime    = 15000 // faults stop at this time at the latest
	recoveryTime = 20000 // the healed cluster has to finish within this time
	maxLatency   = 600   // of a message that got stuck
	clients      = 4
	opsPerClient = 40
)

// Stats shows what a run went through.
type Stats struct {
	Nodes, Elections, Entries       int
	Sent, Dropped, Duplicated       int
	Crashes, TornWrites, Partitions int
	Completed, Unknown, Interrupted int
	Time                            int64
}

func (s *Stats) Add(o Stats) {
	s.Nodes += o.Nodes
	s.Elections += o.Elections
	s.Entries += o.Entries
	s.Sent += o.Sent
	s.Dropped += o.Dropped
	s.Duplicated += o.Duplicated
	s.Crashes += o.Crashes
	s.TornWrites += o.TornWrites
	s.Partitions += o.Partitions
	s.Completed += o.Completed
	s.Unknown += o.Unknown
	s.Interrupted += o.Interrupted
	s.Time += o.Time
}

type event struct {
	at, order int64
	run       func()
}

type queue []event

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	return q[i].at < q[j].at || q[i].at == q[j].at && q[i].order < q[j].order
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x any)   { *q = append(*q, x.(event)) }
func (q *queue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

type server struct {
	id       uint64
	disk     *disk
	replica  *replica.Replica // nil while the node is down
	life     int              // counts restarts; events of an earlier life are void
	period   int64            // of its clock, which is not exact
	flushing bool
	seen     observed
	requests map[uint64]func(replica.Reply)
}

type world struct {
	rand    *rand.Rand
	trace   io.Writer
	now     int64
	order   int64
	queue   queue
	stats   Stats
	err     error
	servers []*server
	cut     map[[2]uint64]bool // messages from the first to the second are lost
	checker *checker
	healed  bool

	dropRate, dupRate, stuckRate float64
	latency                      int64
	maxEntries, maxBytes         int

	tag     uint64
	clients []*client
	history map[string][]linear.Op
}

// Run simulates the cluster for one seed. It returns an error if a property of
// Raft or linearizability was violated, or if the cluster did not recover
// after the faults had stopped. trace may be nil.
func Run(seed uint64, trace io.Writer) (stats Stats, err error) {
	w := &world{
		rand:    rand.New(rand.NewPCG(seed, 0)),
		trace:   trace,
		cut:     map[[2]uint64]bool{},
		checker: newChecker(),
		history: map[string][]linear.Op{},
	}
	defer func() {
		if p := recover(); p != nil {
			stats, err = w.stats, fmt.Errorf("panic: %v", p)
		}
	}()
	w.run()
	w.stats.Time = w.now
	w.stats.Elections = len(w.checker.leaders)
	w.stats.Entries = len(w.checker.commits)
	return w.stats, w.err
}

func (w *world) logf(format string, args ...any) {
	if w.trace != nil {
		fmt.Fprintf(w.trace, "%6d  %s\n", w.now, fmt.Sprintf(format, args...))
	}
}

func (w *world) fail(err error) {
	if w.err == nil && err != nil {
		w.err = err
		w.logf("FAILED: %v", err)
	}
}

func (w *world) after(delay int64, run func()) {
	w.order++
	heap.Push(&w.queue, event{w.now + delay, w.order, run})
}

func (w *world) chance(p float64) bool         { return w.rand.Float64() < p }
func (w *world) between(low, high int64) int64 { return low + w.rand.Int64N(high-low+1) }

func (w *world) run() {
	size := 3
	if w.chance(0.4) {
		size = 5
	}
	w.stats.Nodes = size
	w.dropRate = w.rand.Float64() * 0.2
	w.dupRate = w.rand.Float64() * 0.1
	w.stuckRate = w.rand.Float64() * 0.05
	w.latency = w.between(2, 30)
	w.maxEntries = 1 + w.rand.IntN(6)
	w.maxBytes = 1 + w.rand.IntN(200) // some entries are larger than that
	for i := range size {
		w.servers = append(w.servers, &server{
			id:     uint64(i + 1),
			disk:   &disk{rand: w.rand},
			period: w.between(tick-2, tick+2),
		})
	}
	for _, s := range w.servers {
		w.start(s)
	}
	for range clients {
		w.addClient()
	}
	w.after(w.between(100, 1000), w.nemesis)
	w.after(faultTime, w.heal)
	for w.err == nil {
		if w.healed && w.converged() {
			w.fail(history(w.history))
			return
		}
		if w.now > faultTime+recoveryTime {
			w.fail(fmt.Errorf("no progress: the cluster did not recover within %d time units without faults", recoveryTime))
			return
		}
		e := heap.Pop(&w.queue).(event)
		w.now = e.at
		e.run()
		if !w.healed && w.idle() {
			w.heal()
		}
	}
}

// Nodes

func (w *world) start(s *server) {
	log, state, entries, err := wal.Open(s.disk, int64(len(s.disk.current)), s.id)
	if errors.Is(err, errPower) { // again, while repairing the file
		w.stats.TornWrites++
		w.crash(s)
		return
	}
	if err != nil {
		w.fail(fmt.Errorf("node %d cannot restart: %w", s.id, err))
		return
	}
	var peers []uint64
	for _, p := range w.servers {
		peers = append(peers, p.id)
	}
	s.replica = replica.New(raft.Config{
		ID: s.id, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 3,
		MaxEntries: w.maxEntries, MaxBytes: w.maxBytes, Rand: w.rand,
	}, log, state, entries)
	s.seen = observed{}
	s.flushing = false
	s.requests = map[uint64]func(replica.Reply){}
	w.logf("node %d starts in term %d with %d entries", s.id, state.Term, len(entries))
	w.onNode(s, s.period, func() { w.tick(s) })
}

// onNode schedules something that only happens if the node lives that long.
func (w *world) onNode(s *server, delay int64, run func()) {
	life := s.life
	w.after(delay, func() {
		if s.life == life && s.replica != nil {
			run()
		}
	})
}

func (w *world) tick(s *server) {
	s.replica.Tick()
	w.onNode(s, s.period, func() { w.tick(s) })
	w.touched(s)
}

// touched flushes the node now or lets it collect some more events first, as
// the real server does under load.
func (w *world) touched(s *server) {
	if s.flushing {
		return
	}
	if w.chance(0.7) {
		w.flush(s)
		return
	}
	s.flushing = true
	w.onNode(s, w.between(0, 5), func() {
		s.flushing = false
		w.flush(s)
	})
}

func (w *world) flush(s *server) {
	role, term := s.replica.Raft().Role(), s.replica.Raft().Term()
	messages, replies, err := s.replica.Flush()
	if err != nil {
		w.logf("node %d: %v", s.id, err)
		w.stats.TornWrites++
		w.crash(s)
		return
	}
	if role == raft.Leader && s.seen.leaderOf != term {
		w.logf("node %d leads term %d", s.id, term)
	}
	w.fail(w.checker.node(s.replica.Raft(), &s.seen))
	for _, m := range messages {
		w.fail(w.checker.message(m))
		w.send(m)
	}
	for _, r := range replies {
		answer := s.requests[r.Tag]
		delete(s.requests, r.Tag)
		answer(r)
	}
}

func (w *world) crash(s *server) {
	w.stats.Crashes++
	s.replica = nil
	s.life++
	s.disk.crash()
	w.logf("node %d crashes", s.id)
	down := w.between(50, 1500)
	if w.chance(0.4) { // back before the election it took part in is over
		down = w.between(1, 50)
	}
	w.after(down, func() {
		if s.replica == nil {
			w.start(s)
		}
	})
}

// Network

// deliver runs arrive after the latency of a message, never, or twice.
func (w *world) deliver(arrive func()) {
	w.stats.Sent++
	if !w.healed && w.chance(w.dropRate) {
		w.stats.Dropped++
		return
	}
	copies := 1
	if w.chance(w.dupRate) {
		w.stats.Duplicated++
		copies = 2
	}
	for range copies {
		latency := w.between(1, w.latency)
		if w.chance(w.stuckRate) {
			latency = w.between(w.latency, maxLatency)
		}
		w.after(latency, arrive)
	}
}

func (w *world) send(m raft.Message) {
	if w.cut[[2]uint64{m.From, m.To}] {
		w.stats.Sent++
		w.stats.Dropped++
		return
	}
	data := raft.AppendMessage(nil, m)
	w.deliver(func() {
		s := w.servers[m.To-1]
		if s.replica == nil {
			return
		}
		r := enc.Reader{B: data}
		m := raft.ReadMessage(&r)
		w.fail(r.Done())
		w.logf("%d -> %d  %v term %d index %d/%d entries %d commit %d reject %v hint %d seq %d",
			m.From, m.To, m.Type, m.Term, m.Index, m.LogTerm, len(m.Entries), m.Commit, m.Reject, m.Hint, m.Seq)
		s.replica.Step(m)
		w.touched(s)
	})
}

// Faults

func (w *world) nemesis() {
	if w.healed {
		return
	}
	any := w.servers[w.rand.IntN(len(w.servers))]
	leader := any
	for _, s := range w.servers {
		if s.replica != nil && s.replica.Raft().Role() == raft.Leader {
			leader = s
		}
	}
	switch w.rand.IntN(8) {
	case 0: // two groups that cannot talk to each other
		side := map[uint64]bool{}
		for _, s := range w.servers {
			side[s.id] = w.chance(0.5)
		}
		w.partition(func(from, to uint64) bool { return side[from] != side[to] })
	case 1:
		w.partition(func(from, to uint64) bool { return from == leader.id || to == leader.id })
	case 2: // the leader is heard but hears nothing, or the reverse
		out := w.chance(0.5)
		w.partition(func(from, to uint64) bool { return out && from == leader.id || !out && to == leader.id })
	case 3: // some directions of some links
		w.partition(func(from, to uint64) bool { return w.chance(0.3) })
	case 4:
		clear(w.cut)
		w.logf("network is whole again")
	case 5:
		if leader.replica != nil {
			w.crash(leader)
		}
	case 6: // the power fails in the middle of a write
		any.disk.failIn = 1 + w.rand.IntN(4)
	case 7: // several nodes at once, possibly all of them
		for _, s := range w.servers {
			if s.replica != nil && w.chance(0.6) {
				w.crash(s)
			}
		}
	}
	w.after(w.between(50, 1000), w.nemesis)
}

func (w *world) partition(cut func(from, to uint64) bool) {
	clear(w.cut)
	w.stats.Partitions++
	for _, a := range w.servers {
		for _, b := range w.servers {
			if a != b && cut(a.id, b.id) {
				w.cut[[2]uint64{a.id, b.id}] = true
				w.logf("link %d -> %d is cut", a.id, b.id)
			}
		}
	}
}

func (w *world) heal() {
	if w.healed {
		return
	}
	w.logf("no more faults")
	w.healed = true
	clear(w.cut)
	// A few more operations have to succeed. Working off a long backlog would
	// only take time.
	for _, c := range w.clients {
		c.left = min(c.left, 3)
	}
	for _, s := range w.servers {
		s.disk.failIn = 0
		if s.replica == nil {
			w.start(s)
		}
	}
}

// converged reports whether all clients are done and all nodes have applied
// the same complete log.
func (w *world) converged() bool {
	if !w.idle() {
		return false
	}
	first := w.servers[0].replica
	for _, s := range w.servers {
		n := s.replica.Raft()
		if n.Commit() != uint64(len(n.Log())) || s.replica.Applied() != uint64(len(w.checker.commits)) {
			return false
		}
		if !maps.Equal(s.replica.Store().All(), first.Store().All()) {
			w.fail(fmt.Errorf("nodes %d and %d applied the same log with different results", w.servers[0].id, s.id))
		}
	}
	return true
}

// Clients

type client struct {
	id, seq uint64
	left    int
	op      int // counts operations, to recognise late answers
	busy    bool
	target  int
}

func (w *world) idle() bool {
	for _, c := range w.clients {
		if c.busy || c.left > 0 {
			return false
		}
	}
	return true
}

func (w *world) addClient() {
	c := &client{id: w.rand.Uint64() | 1, left: opsPerClient}
	w.clients = append(w.clients, c)
	w.after(w.between(0, 200), func() { w.next(c) })
}

func (w *world) stamp() int64 { w.order++; return w.order }

func (w *world) next(c *client) {
	if c.left == 0 {
		return
	}
	c.left--
	c.op++
	c.busy = true
	key := string(rune('a' + w.rand.IntN(3)))
	op := linear.Op{Call: w.stamp(), Return: linear.Pending}
	switch p := w.rand.Float64(); {
	case p < 0.4:
		op.Kind = linear.Get
	case p < 0.85:
		op.Kind = linear.Put
		op.Value = fmt.Sprintf("%x.%d", c.id&0xffff, c.op)
	default:
		op.Kind = linear.Delete
	}
	if op.Kind != linear.Get {
		c.seq++
	}
	w.history[key] = append(w.history[key], op)
	w.attempt(c, c.op, key, len(w.history[key])-1)
}

// attempt sends the operation to one node and tries again until an answer
// arrives. Like a real client it does not know why there is none.
func (w *world) attempt(c *client, number int, key string, index int) {
	if c.op != number || !c.busy {
		return
	}
	op := &w.history[key][index]
	command := kv.Command{Op: kv.Put, Client: c.id, Seq: c.seq, Key: key, Value: op.Value}
	if op.Kind == linear.Delete {
		command.Op = kv.Delete
	}
	s := w.servers[c.target]
	get := op.Kind == linear.Get
	w.deliver(func() {
		if s.replica == nil {
			return
		}
		w.tag++
		tag := w.tag
		s.requests[tag] = func(r replica.Reply) {
			w.deliver(func() { w.answer(c, number, key, index, r) })
		}
		if get {
			s.replica.Get(tag, key)
		} else {
			s.replica.Write(tag, command)
		}
		w.touched(s)
	})
	w.after(w.between(50, 500), func() {
		if c.op != number || !c.busy {
			return
		}
		if w.chance(0.03) { // the client gives up and never learns the outcome
			w.stats.Unknown++
			c.id, c.seq, c.busy = w.rand.Uint64()|1, 0, false
			w.next(c)
			return
		}
		if w.healed { // no more luck: every node gets its turn
			c.target = (c.target + 1) % len(w.servers)
		} else {
			c.target = w.rand.IntN(len(w.servers))
		}
		w.attempt(c, number, key, index)
	})
}

func (w *world) answer(c *client, number int, key string, index int, r replica.Reply) {
	if c.op != number || !c.busy {
		return
	}
	if r.Err != nil {
		if r.Err == replica.ErrInterrupted {
			w.stats.Interrupted++
		}
		return // the timer of the attempt tries again
	}
	op := &w.history[key][index]
	op.Return = w.stamp()
	op.Existed = r.Existed
	if op.Kind == linear.Get {
		op.Value = r.Value
	}
	w.logf("client %x: kind %d key %s value %q existed %v", c.id&0xffff, op.Kind, key, op.Value, op.Existed)
	w.stats.Completed++
	c.busy = false
	w.after(w.between(0, 100), func() { w.next(c) })
}
