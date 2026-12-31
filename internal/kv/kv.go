// Package kv is the state machine that the cluster replicates: a map from
// strings to strings that applies every command exactly once.
package kv

import (
	"errors"

	"github.com/KNCn23/raft-kv/internal/enc"
)

type Op uint8

const (
	Put Op = iota + 1
	Delete
)

// Command is a write. A client numbers its commands 1, 2, 3... and repeats a
// command with the same number until it gets an answer.
type Command struct {
	Op          Op
	Client, Seq uint64
	Key, Value  string
}

func (c Command) Encode() []byte {
	b := []byte{byte(c.Op)}
	b = enc.U64(b, c.Client)
	b = enc.U64(b, c.Seq)
	b = enc.Bytes(b, []byte(c.Key))
	return enc.Bytes(b, []byte(c.Value))
}

func Decode(b []byte) (Command, error) {
	r := enc.Reader{B: b}
	c := Command{Op: Op(r.U8()), Client: r.U64(), Seq: r.U64(), Key: string(r.Bytes()), Value: string(r.Bytes())}
	return c, r.Done()
}

// ErrOldCommand is the answer to a command that is older than the latest one
// of the same client. Its own answer is no longer known.
var ErrOldCommand = errors.New("the client has already sent a newer command")

// Result of a command. Existed says whether the key had a value before.
type Result struct {
	Existed bool
	Err     error
}

type session struct {
	seq    uint64
	result Result
}

type Store struct {
	data     map[string]string
	sessions map[uint64]session
}

func New() *Store {
	return &Store{data: map[string]string{}, sessions: map[uint64]session{}}
}

func (s *Store) Get(key string) (value string, ok bool) {
	value, ok = s.data[key]
	return value, ok
}

// All returns the store's own map. The caller must not change it.
func (s *Store) All() map[string]string { return s.data }

// Apply executes c unless it was executed before, in which case it returns the
// first result again.
func (s *Store) Apply(c Command) Result {
	last := s.sessions[c.Client]
	if c.Seq == last.seq {
		return last.result
	}
	if c.Seq < last.seq {
		return Result{Err: ErrOldCommand}
	}
	var r Result
	_, r.Existed = s.data[c.Key]
	switch c.Op {
	case Put:
		s.data[c.Key] = c.Value
	case Delete:
		delete(s.data, c.Key)
	}
	s.sessions[c.Client] = session{c.Seq, r}
	return r
}
