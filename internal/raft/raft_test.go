package raft

import (
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/KNCn23/raft-kv/internal/enc"
)

func newNode(id uint64, size int, state State, entries ...Entry) *Node {
	var peers []uint64
	for i := range size {
		peers = append(peers, uint64(i+1))
	}
	return New(Config{
		ID: id, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 3,
		MaxEntries: 100, MaxBytes: 1 << 20, Rand: rand.New(rand.NewPCG(id, 0)),
	}, state, entries)
}

func entries(terms ...uint64) []Entry {
	var list []Entry
	for i, term := range terms {
		list = append(list, Entry{Index: uint64(i + 1), Term: term, Data: []byte{byte(term)}})
	}
	return list
}

func terms(n *Node) []uint64 {
	var list []uint64
	for _, e := range n.Log() {
		list = append(list, e.Term)
	}
	return list
}

// elect makes n the leader with the votes of the given nodes.
func elect(t *testing.T, n *Node, voters ...uint64) {
	t.Helper()
	n.campaign()
	for _, v := range voters {
		n.Step(Message{Type: VoteResponse, From: v, To: n.ID(), Term: n.Term()})
	}
	if n.Role() != Leader {
		t.Fatalf("node %d is a %v after its election", n.ID(), n.Role())
	}
}

func TestSingleNodeCommitsAlone(t *testing.T) {
	n := newNode(1, 1, State{})
	for range 20 {
		n.Tick()
	}
	if _, _, err := n.Propose([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := n.Read(7); err != nil {
		t.Fatal(err)
	}
	r := n.Ready()
	if len(r.Committed) != 2 || len(r.Reads) != 1 || !r.Save {
		t.Fatalf("%+v", r)
	}
}

func TestVotes(t *testing.T) {
	for _, c := range []struct {
		name        string
		index, term uint64
		vote        uint64
		granted     bool
	}{
		{"same log", 3, 2, 0, true},
		{"longer log", 4, 2, 0, true},
		{"shorter log", 2, 2, 0, false},
		{"longer log of an older term", 9, 1, 0, false},
		{"shorter log of a newer term", 1, 3, 0, true},
		{"already voted for another", 3, 2, 3, false},
		{"already voted for it", 3, 2, 2, true},
	} {
		n := newNode(1, 3, State{Term: 5, Vote: c.vote}, entries(1, 1, 2)...)
		n.Step(Message{Type: VoteRequest, From: 2, To: 1, Term: 5, Index: c.index, LogTerm: c.term})
		r := n.Ready()
		if len(r.Messages) != 1 || r.Messages[0].Reject == c.granted {
			t.Errorf("%s: %+v", c.name, r.Messages)
		}
		if c.granted && r.State.Vote != 2 {
			t.Errorf("%s: the vote is not saved", c.name)
		}
	}
}

// Figure 8 of the paper: an entry of an earlier term that is on a majority can
// still be replaced, so it must not count as committed.
func TestEarlierTermIsNotCommittedByCounting(t *testing.T) {
	n := newNode(1, 5, State{Term: 3}, entries(1, 2)...)
	elect(t, n, 2, 3) // term 4, whose first entry has index 3
	for _, peer := range []uint64{2, 3} {
		n.Step(Message{Type: AppendResponse, From: peer, To: 1, Term: 4, Index: 2})
	}
	if n.Commit() != 0 {
		t.Fatalf("committed %d", n.Commit())
	}
	for _, peer := range []uint64{2, 3} {
		n.Step(Message{Type: AppendResponse, From: peer, To: 1, Term: 4, Index: 3})
	}
	if n.Commit() != 3 {
		t.Fatalf("committed %d, want 3", n.Commit())
	}
}

// Figure 7 of the paper: whatever a follower's log looks like, the leader
// makes it equal to its own.
func TestFollowerLogsAreRepaired(t *testing.T) {
	for _, follower := range [][]uint64{
		{},
		{1, 1, 1, 4, 4, 5, 5, 6, 6},
		{1, 1, 1, 4},
		{1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6},
		{1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7},
		{1, 1, 1, 4, 4, 4, 4},
		{1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3},
	} {
		leader := newNode(1, 3, State{Term: 7}, entries(1, 1, 1, 4, 4, 5, 5, 6, 6, 6)...)
		elect(t, leader, 3)
		f := newNode(2, 3, State{Term: 7}, entries(follower...)...)
		rounds := 0
		for ; rounds < 20 && !reflect.DeepEqual(f.Log(), leader.Log()); rounds++ {
			for range 3 {
				leader.Tick()
			}
			for _, m := range leader.Ready().Messages {
				if m.To == 2 {
					f.Step(m)
				}
			}
			for _, m := range f.Ready().Messages {
				leader.Step(m)
			}
		}
		if !reflect.DeepEqual(f.Log(), leader.Log()) {
			t.Errorf("follower %v ended with %v, leader has %v", follower, terms(f), terms(leader))
		}
		if rounds > 5 {
			t.Errorf("follower %v took %d rounds", follower, rounds)
		}
	}
}

func TestDelayedAppendKeepsNewerEntries(t *testing.T) {
	n := newNode(1, 3, State{Term: 1})
	all := entries(1, 1, 1)
	n.Step(Message{Type: AppendRequest, From: 2, To: 1, Term: 1, Entries: all})
	n.Step(Message{Type: AppendRequest, From: 2, To: 1, Term: 1, Entries: all[:1], Commit: 3})
	if len(n.Log()) != 3 {
		t.Fatalf("log was cut to %d entries", len(n.Log()))
	}
	if n.Commit() != 1 {
		t.Fatalf("committed %d entries, only 1 is known to match", n.Commit())
	}
}

func TestReadNeedsMajorityAndOwnCommit(t *testing.T) {
	n := newNode(1, 3, State{Term: 1}, entries(1)...)
	if err := n.Read(1); err != ErrNotLeader {
		t.Fatal(err)
	}
	elect(t, n, 2)
	if err := n.Read(1); err != ErrNotReady {
		t.Fatal(err)
	}
	n.Step(Message{Type: AppendResponse, From: 2, To: 1, Term: 2, Index: 2})
	if err := n.Read(1); err != nil {
		t.Fatal(err)
	}
	r := n.Ready()
	if len(r.Reads) != 0 || len(r.Messages) == 0 {
		t.Fatalf("read was served without a majority: %+v", r)
	}
	// An answer to an older heartbeat proves nothing about now.
	n.Step(Message{Type: AppendResponse, From: 2, To: 1, Term: 2, Index: 2, Seq: 0})
	if r = n.Ready(); len(r.Reads) != 0 {
		t.Fatal("read was served by an old answer")
	}
	n.Step(Message{Type: AppendResponse, From: 3, To: 1, Term: 2, Index: 2, Seq: 1})
	if r = n.Ready(); len(r.Reads) != 1 {
		t.Fatal("read was not served")
	}
}

func TestLeaderWithoutMajorityStepsDown(t *testing.T) {
	n := newNode(1, 5, State{})
	elect(t, n, 2, 3)
	for i := range 40 { // two of four peers answer: enough
		n.Tick()
		if i%5 == 0 {
			for _, peer := range []uint64{2, 3} {
				n.Step(Message{Type: AppendResponse, From: peer, To: 1, Term: 1})
			}
		}
	}
	if n.Role() != Leader {
		t.Fatal("stepped down with a majority")
	}
	for range 20 {
		n.Tick()
		n.Step(Message{Type: AppendResponse, From: 2, To: 1, Term: n.Term()})
	}
	if n.Role() == Leader || n.Leader() == 1 {
		t.Fatal("still leads without a majority")
	}
}

func TestVoteRestartsTheTimer(t *testing.T) {
	n := newNode(1, 3, State{})
	for range 9 {
		n.Tick()
	}
	n.Step(Message{Type: VoteRequest, From: 2, To: 1, Term: 1})
	for range 9 {
		n.Tick()
	}
	if n.Term() != 1 {
		t.Fatal("did not give the candidate time to win")
	}
}

func TestMessageEncoding(t *testing.T) {
	m := Message{
		Type: AppendRequest, From: 1, To: 2, Term: 3, Index: 4, LogTerm: 5,
		Entries: []Entry{{Index: 5, Term: 5, Data: []byte("abc")}, {Index: 6, Term: 7, Data: []byte{}}},
		Commit:  8, Reject: true, Hint: 9, Seq: 10,
	}
	b := AppendMessage(nil, m)
	r := enc.Reader{B: b}
	if got := ReadMessage(&r); r.Done() != nil || !reflect.DeepEqual(got, m) {
		t.Fatalf("%+v, %v", got, r.Err)
	}
	for i := range b {
		r := enc.Reader{B: b[:i]}
		if ReadMessage(&r); r.Done() == nil {
			t.Fatalf("a message cut to %d of %d bytes was accepted", i, len(b))
		}
	}
}
