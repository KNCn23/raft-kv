package sim

import (
	"fmt"
	"slices"

	"github.com/KNCn23/raft-kv/internal/linear"
	"github.com/KNCn23/raft-kv/internal/raft"
)

type slot struct{ index, term uint64 }

type content struct {
	previous uint64 // term of the entry before
	data     string
}

type committed struct {
	term   uint64
	data   string
	inTerm uint64 // term of the node that committed it first
}

// checker sees the whole cluster at once and verifies the safety properties
// of figure 3 of the Raft paper after every step of every node.
type checker struct {
	leaders map[uint64]uint64            // term -> node
	votes   map[uint64]map[uint64]uint64 // term -> voter -> candidate
	entries map[slot]content
	commits []committed // commits[i] has index i+1
}

func newChecker() *checker {
	return &checker{
		leaders: map[uint64]uint64{},
		votes:   map[uint64]map[uint64]uint64{},
		entries: map[slot]content{},
	}
}

// observed is what the checker already knows about one running node.
type observed struct {
	log      []uint64 // terms
	commit   uint64
	leaderOf uint64
}

func (c *checker) node(n *raft.Node, o *observed) error {
	log := n.Log()

	// Log matching: an index and a term identify an entry and, through the
	// term of the previous entry, everything before it.
	for i := len(log); i > 0 && (i > len(o.log) || o.log[i-1] != log[i-1].Term); i-- {
		e := log[i-1]
		now := content{data: string(e.Data)}
		if i > 1 {
			now.previous = log[i-2].Term
		}
		if before, ok := c.entries[slot{e.Index, e.Term}]; ok && before != now {
			return fmt.Errorf("log matching: node %d has a different entry %d of term %d than another node", n.ID(), e.Index, e.Term)
		}
		c.entries[slot{e.Index, e.Term}] = now
	}
	o.log = o.log[:0]
	for _, e := range log {
		o.log = append(o.log, e.Term)
	}

	// Election safety and leader completeness.
	if n.Role() == raft.Leader && o.leaderOf != n.Term() {
		o.leaderOf = n.Term()
		if other, ok := c.leaders[n.Term()]; ok && other != n.ID() {
			return fmt.Errorf("election safety: nodes %d and %d both lead term %d", other, n.ID(), n.Term())
		}
		c.leaders[n.Term()] = n.ID()
		for i, e := range c.commits {
			if e.inTerm < n.Term() && (i >= len(log) || log[i].Term != e.term) {
				return fmt.Errorf("leader completeness: node %d leads term %d without entry %d, committed in term %d", n.ID(), n.Term(), i+1, e.inTerm)
			}
		}
	}

	// State machine safety: all nodes commit the same entries, forever.
	if n.Commit() < o.commit || n.Commit() > uint64(len(log)) {
		return fmt.Errorf("commit index of node %d went from %d to %d with %d entries", n.ID(), o.commit, n.Commit(), len(log))
	}
	for ; o.commit < n.Commit(); o.commit++ {
		e := log[o.commit]
		if int(o.commit) == len(c.commits) {
			c.commits = append(c.commits, committed{e.Term, string(e.Data), n.Term()})
		} else if was := c.commits[o.commit]; was.term != e.Term || was.data != string(e.Data) {
			return fmt.Errorf("state machine safety: node %d committed entry %d of term %d, before it was of term %d", n.ID(), e.Index, e.Term, was.term)
		}
	}
	return nil
}

// message checks that nobody votes twice in a term, not even after a crash.
func (c *checker) message(m raft.Message) error {
	candidate := m.To
	switch {
	case m.Type == raft.VoteRequest:
		candidate = m.From
	case m.Type != raft.VoteResponse || m.Reject:
		return nil
	}
	if c.votes[m.Term] == nil {
		c.votes[m.Term] = map[uint64]uint64{}
	}
	if before, ok := c.votes[m.Term][m.From]; ok && before != candidate {
		return fmt.Errorf("one vote per term: node %d voted for %d and %d in term %d", m.From, before, candidate, m.Term)
	}
	c.votes[m.Term][m.From] = candidate
	return nil
}

// history checks what the clients saw.
func history(ops map[string][]linear.Op) error {
	keys := make([]string, 0, len(ops))
	for key := range ops {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		if !linear.Check(ops[key]) {
			return fmt.Errorf("linearizability: no order of the %d operations on key %q explains their results", len(ops[key]), key)
		}
	}
	return nil
}
