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

const maxPending = 4096

// Reply answers the request that was submitted with the same Tag.
type Reply struct {
	Tag     uint64
	Value   string // Get
	Existed bool   // Get: the key exists; Write: it existed before
	Err     error
}

type write struct{ tag, index, term uint64 }

type read struct {
	tag, term uint64
	key       string
}

type Replica struct {
	node    *raft.Node
	log     *wal.Log
	store   *kv.Store
	applied uint64

	writes  []write // by index
	reads   []read  // by age, as raft confirms them
	replies []Reply
}

func New(cfg raft.Config, log *wal.Log, state raft.State, entries []raft.Entry) *Replica {
	return &Replica{node: raft.New(cfg, state, entries), log: log, store: kv.New()}
}

func (r *Replica) Raft() *raft.Node { return r.node }
func (r *Replica) Store() *kv.Store { return r.store }
func (r *Replica) Applied() uint64  { return r.applied }

func (r *Replica) Tick()               { r.node.Tick() }
func (r *Replica) Step(m raft.Message) { r.node.Step(m) }

// Write starts a put or delete. Its Reply comes from a later Flush.
func (r *Replica) Write(tag uint64, c kv.Command) {
	if len(r.writes) >= maxPending {
		r.replies = append(r.replies, Reply{Tag: tag, Err: ErrBusy})
		return
	}
	index, term, err := r.node.Propose(c.Encode())
	if err != nil {
		r.replies = append(r.replies, Reply{Tag: tag, Err: err})
		return
	}
	r.writes = append(r.writes, write{tag, index, term})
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
	leading := func(term uint64) bool {
		return r.node.Role() == raft.Leader && r.node.Term() == term
	}
	for len(r.writes) > 0 && !leading(r.writes[0].term) {
		r.interrupt(r.writes[0].tag)
		r.writes = r.writes[1:]
	}
	for len(r.reads) > 0 && !leading(r.reads[0].term) {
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
		w := r.writes[0]
		r.writes = r.writes[1:]
		if w.index == e.Index && w.term == e.Term {
			r.replies = append(r.replies, Reply{Tag: w.tag, Existed: result.Existed, Err: result.Err})
		} else {
			r.interrupt(w.tag)
		}
	}
	return nil
}
