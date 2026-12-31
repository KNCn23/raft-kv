package replica

import (
	"math/rand/v2"
	"testing"

	"github.com/KNCn23/raft-kv/internal/kv"
	"github.com/KNCn23/raft-kv/internal/raft"
	"github.com/KNCn23/raft-kv/internal/wal"
)

// leader returns node 1 of 3 as the leader of term 1, with entry 1 committed.
func leader(t *testing.T) *Replica {
	t.Helper()
	log, state, entries, err := wal.OpenDir(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { log.Close() })
	r := New(raft.Config{
		ID: 1, Peers: []uint64{1, 2, 3}, ElectionTicks: 10, HeartbeatTicks: 3,
		MaxEntries: 10, MaxBytes: 1 << 20, Rand: rand.New(rand.NewPCG(1, 1)),
	}, log, state, entries)
	for r.Raft().Role() != raft.Candidate {
		r.Tick()
	}
	r.Step(raft.Message{Type: raft.VoteResponse, From: 2, To: 1, Term: 1})
	flush(t, r)
	r.Step(raft.Message{Type: raft.AppendResponse, From: 2, To: 1, Term: 1, Index: 1})
	flush(t, r)
	if r.Applied() != 1 {
		t.Fatal("not a working leader")
	}
	return r
}

func flush(t *testing.T, r *Replica) []Reply {
	t.Helper()
	_, replies, err := r.Flush()
	if err != nil {
		t.Fatal(err)
	}
	return replies
}

func TestWriteIsAnsweredAfterCommit(t *testing.T) {
	r := leader(t)
	r.Write(5, kv.Command{Op: kv.Put, Client: 1, Seq: 1, Key: "k", Value: "v"})
	if replies := flush(t, r); len(replies) != 0 {
		t.Fatalf("answered too early: %+v", replies)
	}
	r.Step(raft.Message{Type: raft.AppendResponse, From: 3, To: 1, Term: 1, Index: 2})
	if replies := flush(t, r); len(replies) != 1 || replies[0].Tag != 5 || replies[0].Err != nil {
		t.Fatalf("%+v", replies)
	}
}

// The new leader's entry takes the place of our write and is committed, all
// before the next Flush. The write must not be confirmed. This is too rare for
// the simulation to find.
func TestReplacedWriteIsNotConfirmed(t *testing.T) {
	r := leader(t)
	r.Write(5, kv.Command{Op: kv.Put, Client: 1, Seq: 1, Key: "k", Value: "lost"})
	r.Get(6, "k")
	flush(t, r)
	other := kv.Command{Op: kv.Put, Client: 2, Seq: 1, Key: "k", Value: "kept"}
	r.Step(raft.Message{
		Type: raft.AppendRequest, From: 2, To: 1, Term: 2, Index: 1, LogTerm: 1, Commit: 2,
		Entries: []raft.Entry{{Index: 2, Term: 2, Data: other.Encode()}},
	})
	replies := flush(t, r)
	if len(replies) != 2 {
		t.Fatalf("%+v", replies)
	}
	for _, reply := range replies {
		if reply.Err != ErrInterrupted {
			t.Fatalf("%+v", reply)
		}
	}
	if v, _ := r.Store().Get("k"); v != "kept" {
		t.Fatal(v)
	}
}
