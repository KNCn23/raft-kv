// Package linear checks whether a history of concurrent operations on one key
// is linearizable: whether every operation can be given a single moment
// between its call and its return so that, in that order, all results are
// those of a plain variable.
//
// It is the search of Wing & Gong with the memoization of Lowe ("Testing for
// linearizability"), which remembers the combinations of finished operations
// and state that have already been tried.
package linear

import (
	"cmp"
	"encoding/binary"
	"math"
	"slices"
)

type Kind uint8

const (
	Get Kind = iota
	Put
	Delete
)

// Pending is the Return of an operation whose outcome was never learned. It
// may have happened at any time after its call, or not at all.
const Pending = math.MaxInt64

type Op struct {
	Kind         Kind
	Call, Return int64
	Value        string // the value written, or the value that Get returned
	Existed      bool   // the reported answer: did the key have a value before?
}

type state struct {
	exists bool
	value  string
}

func (op Op) apply(s state) (state, bool) {
	known := op.Return != Pending
	if known && op.Existed != s.exists {
		return s, false
	}
	switch op.Kind {
	case Put:
		return state{true, op.Value}, true
	case Delete:
		return state{}, true
	default:
		return s, !known || op.Value == s.value
	}
}

// node is a call or a return in a doubly linked list ordered by time.
type node struct {
	op         int
	ret        *node // of a call: the matching return
	prev, next *node
}

func (n *node) unlink() {
	n.prev.next = n.next
	if n.next != nil {
		n.next.prev = n.prev
	}
}

func (n *node) relink() {
	n.prev.next = n
	if n.next != nil {
		n.next.prev = n
	}
}

// Check reports whether ops, all on the same key, are linearizable for a key
// that starts without a value. Calls and returns need distinct times.
func Check(ops []Op) bool {
	type event struct {
		at   int64
		op   int
		call bool
	}
	var events []event
	for i, op := range ops {
		if op.Kind == Get && op.Return == Pending {
			continue // says nothing
		}
		events = append(events, event{op.Call, i, true}, event{op.Return, i, false})
	}
	slices.SortStableFunc(events, func(a, b event) int { return cmp.Compare(a.at, b.at) })

	head := &node{}
	last := head
	calls := map[int]*node{}
	for _, e := range events {
		n := &node{op: e.op, prev: last}
		last.next, last = n, n
		if e.call {
			calls[e.op] = n
		} else {
			calls[e.op].ret = n
		}
	}

	type step struct {
		call   *node
		before state
	}
	var (
		done  = make([]uint64, len(ops)/64+1)
		seen  = map[string]bool{}
		stack []step
		s     state
	)
	key := func(s state) string {
		b := make([]byte, 0, 8*len(done)+1+len(s.value))
		for _, w := range done {
			b = binary.LittleEndian.AppendUint64(b, w)
		}
		if s.exists {
			b = append(b, 1)
		}
		return string(append(b, s.value...))
	}
	for n := head.next; head.next != nil; {
		if n.ret != nil { // a call: try to let it happen now
			if next, ok := ops[n.op].apply(s); ok {
				done[n.op/64] |= 1 << (n.op % 64)
				if k := key(next); !seen[k] {
					seen[k] = true
					stack = append(stack, step{n, s})
					s = next
					n.unlink()
					n.ret.unlink()
					n = head.next
					continue
				}
				done[n.op/64] &^= 1 << (n.op % 64)
			}
			n = n.next
			continue
		}
		// This operation has returned, so something before it must have
		// happened differently.
		if len(stack) == 0 {
			return false
		}
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		s = top.before
		done[top.call.op/64] &^= 1 << (top.call.op % 64)
		top.call.ret.relink()
		top.call.relink()
		n = top.call.next
	}
	return true
}
