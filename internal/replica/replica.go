// Package replica joins the Raft node, its log file and the key-value store.
// It is still free of clocks and goroutines: the server and the simulation
// both drive this code, so what is tested is what runs.
package replica

import (
	"errors"
	"fmt"

	"github.com/KNCn23/raft-kv/internal/kv"
	"github.com/KNCn23/raft-kv/internal/raft"
	"github.com/KNCn23/raft-kv/internal/wal"
)

var (
	// ErrInterrupted means that leadership was lost while the request was
	// running. A write may or may not take effect; repeating it with the same
	// client and sequence number is safe.
	ErrInterrupted = errors.New("leadership changed during the request")
	ErrBusy        = errors.New("too many requests in progress")
)

// Limits for requests that wait for an answer. Without them, a leader that has
// lost its majority would collect writes until it notices.
const (
	maxPending      = 4096
	maxPendingBytes = 64 << 20
)

// Reply answers the request that was submitted with the same Tag.
type Reply struct {
	Tag     uint64
	Value   string // Get
	Existed bool   // Get: the key exists; Write: it existed before
	Err     error
}

type write struct {
	index, term uint64
	size        int
	id          commandID
	tags        []uint64 // more than one if the client has asked again
}

type commandID struct{ client, seq uint64 }

type read struct {
	tag, term uint64
	key       string
}

type Replica struct {
	node    *raft.Node
	log     *wal.Log
	store   *kv.Store
	applied uint64

	writes  []*write // by index
	byID    map[commandID]*write
	waiting int    // tags in writes
	bytes   int    // size of writes
	reads   []read // by age, as raft confirms them
	replies []Reply
}

func New(cfg raft.Config, log *wal.Log, state raft.State, entries []raft.Entry) *Replica {
	return &Replica{node: raft.New(cfg, state, entries), log: log, store: kv.New(), byID: map[commandID]*write{}}
}

func (r *Replica) Raft() *raft.Node { return r.node }
func (r *Replica) Store() *kv.Store { return r.store }
func (r *Replica) Applied() uint64  { return r.applied }

func (r *Replica) Tick()               { r.node.Tick() }
func (r *Replica) Step(m raft.Message) { r.node.Step(m) }

// Write starts a put or delete. Its Reply comes from a later Flush.
func (r *Replica) Write(tag uint64, c kv.Command) {
	fail := func(err error) { r.replies = append(r.replies, Reply{Tag: tag, Err: err}) }
	if r.waiting >= maxPending {
		fail(ErrBusy)
		return
	}
	id := commandID{c.Client, c.Seq}
	if w := r.byID[id]; w != nil && r.leading(w.term) {
		w.tags = append(w.tags, tag) // no need for a second log entry
		r.waiting++
		return
	}
	data := c.Encode()
	if r.bytes+len(data) > maxPendingBytes {
		fail(ErrBusy)
		return
	}
	index, term, err := r.node.Propose(data)
	if err != nil {
		fail(err)
		return
	}
	w := &write{index: index, term: term, size: len(data), id: id, tags: []uint64{tag}}
	r.writes = append(r.writes, w)
	r.byID[id] = w
	r.waiting++
	r.bytes += w.size
}

func (r *Replica) leading(term uint64) bool {
	return r.node.Role() == raft.Leader && r.node.Term() == term
}

// finish answers the oldest write.
func (r *Replica) finish(reply Reply) {
	w := r.writes[0]
	r.writes = r.writes[1:]
	if r.byID[w.id] == w {
		delete(r.byID, w.id)
	}
	r.waiting -= len(w.tags)
	r.bytes -= w.size
	for _, reply.Tag = range w.tags {
		r.replies = append(r.replies, reply)
	}
}

// Get starts a linearizable read. Its Reply comes from a later Flush.
func (r *Replica) Get(tag uint64, key string) {
	err := ErrBusy
	if len(r.reads) < maxPending {
		err = r.node.Read(tag)
	}
	if err != nil {
		r.replies = append(r.replies, Reply{Tag: tag, Err: err})
		return
	}
	r.reads = append(r.reads, read{tag, r.node.Term(), key})
}

// Flush makes everything since the last call durable, applies what has been
// committed, and only then releases messages and replies. After an error the
// replica must be thrown away and restarted from its log.
func (r *Replica) Flush() ([]raft.Message, []Reply, error) {
	ready := r.node.Ready()
	if ready.Save {
		if err := r.log.Save(ready.State, ready.Entries); err != nil {
			return nil, nil, fmt.Errorf("saving the log: %w", err)
		}
	}
	for _, e := range ready.Committed {
		if err := r.apply(e); err != nil {
			return nil, nil, err
		}
	}
	for _, tag := range ready.Reads {
		// Reads of an earlier term were never confirmed and never will be.
		for r.reads[0].tag != tag {
			r.interrupt(r.reads[0].tag)
			r.reads = r.reads[1:]
		}
		value, ok := r.store.Get(r.reads[0].key)
		r.replies = append(r.replies, Reply{Tag: tag, Value: value, Existed: ok})
		r.reads = r.reads[1:]
	}
	for len(r.writes) > 0 && !r.leading(r.writes[0].term) {
		r.finish(Reply{Err: ErrInterrupted})
	}
	for len(r.reads) > 0 && !r.leading(r.reads[0].term) {
		r.interrupt(r.reads[0].tag)
		r.reads = r.reads[1:]
	}
	replies := r.replies
	r.replies = nil
	return ready.Messages, replies, nil
}

func (r *Replica) interrupt(tag uint64) {
	r.replies = append(r.replies, Reply{Tag: tag, Err: ErrInterrupted})
}

func (r *Replica) apply(e raft.Entry) error {
	r.applied = e.Index
	var result kv.Result
	if len(e.Data) > 0 {
		c, err := kv.Decode(e.Data)
		if err != nil {
			return fmt.Errorf("entry %d: %w", e.Index, err)
		}
		result = r.store.Apply(c)
	}
	for len(r.writes) > 0 && r.writes[0].index <= e.Index {
		if w := r.writes[0]; w.index == e.Index && w.term == e.Term {
			r.finish(Reply{Existed: result.Existed, Err: result.Err})
		} else {
			r.finish(Reply{Err: ErrInterrupted})
		}
	}
	return nil
}
