package demo

import (
	"reflect"
	"testing"
)

// until advances the world until ok or fails after a virtual minute.
func until(t *testing.T, w *World, what string, ok func() bool) {
	t.Helper()
	for range 1200 {
		if ok() {
			return
		}
		w.Advance(50)
	}
	t.Fatalf("this did not happen: %s", what)
}

type story struct {
	*World
	events []Event
}

func (s *story) saw(kind string) func() bool {
	return func() bool {
		s.events = append(s.events, s.State().Events...)
		for i, e := range s.events {
			if e.Kind == kind {
				s.events = s.events[i+1:]
				return true
			}
		}
		return false
	}
}

func (s *story) agree() bool {
	state := s.State()
	s.events = append(s.events, state.Events...)
	nodes := state.Nodes
	for _, n := range nodes {
		if !n.Up || len(n.Log) == 0 || n.Commit != uint64(len(n.Log)) || !reflect.DeepEqual(n.Log, nodes[0].Log) {
			return false
		}
	}
	return true
}

func TestLeaderCrash(t *testing.T) {
	for seed := range uint64(50) {
		s := &story{World: New(5, seed)}
		s.Ask("put", "color", "blue")
		until(t, s.World, "first write", s.saw("put"))
		old := s.Leader()
		s.Crash(old)
		s.Ask("get", "color", "")
		until(t, s.World, "read after the crash", s.saw("get"))
		if s.Leader() == old {
			t.Fatal("a dead node leads")
		}
		s.Ask("delete", "color", "")
		until(t, s.World, "delete", s.saw("delete"))
		s.Restart(old)
		until(t, s.World, "agreement", s.agree)
	}
}

// What the page invites to try: cut the leader off with one other node, write,
// and watch the unconfirmed entry disappear after the reunion.
func TestSplit(t *testing.T) {
	replaced := 0
	for seed := range uint64(50) {
		s := &story{World: New(5, seed)}
		s.Ask("put", "color", "blue")
		until(t, s.World, "first write", s.saw("put"))
		old := s.Leader()
		s.SetAway(old, true)
		s.SetAway(old%5+1, true)
		s.Ask("put", "color", "red")
		until(t, s.World, "write on the larger side", s.saw("put"))
		if n := s.Leader(); n == old || n == old%5+1 {
			t.Fatal("the minority confirmed a write")
		}
		s.SetAway(old, false)
		s.SetAway(old%5+1, false)
		until(t, s.World, "agreement", s.agree)
		if s.saw("replaced")() {
			replaced++
		}
		for _, n := range s.State().Nodes {
			if n.Data["color"] != "red" {
				t.Fatalf("%+v", n.Data)
			}
		}
	}
	if replaced < 40 {
		t.Errorf("only %d of 50 runs show a replaced entry", replaced)
	}
}

func TestNoMajority(t *testing.T) {
	s := &story{World: New(5, 1)}
	until(t, s.World, "agreement", s.agree)
	for id := 1; id <= 3; id++ {
		s.Crash(id)
	}
	s.Ask("put", "k", "v")
	s.Advance(60000)
	if s.saw("put")() {
		t.Fatal("two of five nodes confirmed a write")
	}
	if s.State().Request == nil {
		t.Fatal("the client gave up")
	}
	s.Restart(1)
	until(t, s.World, "write", s.saw("put"))
}

func TestAskIsLimited(t *testing.T) {
	w := New(5, 1)
	for range maxQueue {
		if !w.Ask("put", "k", "v") {
			t.Fatal("refused too early")
		}
	}
	if w.Ask("put", "k", "v") || w.Ask("put", "", "v") {
		t.Fatal("accepted")
	}
	w.Crash(0)
	w.Crash(9) // must not panic
}
