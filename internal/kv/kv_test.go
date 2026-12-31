package kv

import "testing"

func TestCommandsApplyOnce(t *testing.T) {
	s := New()
	put := Command{Op: Put, Client: 1, Seq: 1, Key: "k", Value: "a"}
	if r := s.Apply(put); r.Existed || r.Err != nil {
		t.Fatal(r)
	}
	s.Apply(Command{Op: Put, Client: 2, Seq: 1, Key: "k", Value: "b"})
	if r := s.Apply(put); r.Existed || r.Err != nil {
		t.Fatal("a repeated command has to get its first result:", r)
	}
	if v, _ := s.Get("k"); v != "b" {
		t.Fatalf("a repeated command was applied again: %q", v)
	}
	if r := s.Apply(Command{Op: Delete, Client: 1, Seq: 2, Key: "k"}); !r.Existed {
		t.Fatal(r)
	}
	if _, ok := s.Get("k"); ok {
		t.Fatal("still there")
	}
	if r := s.Apply(put); r.Err != ErrOldCommand {
		t.Fatal(r)
	}
}

func TestEncoding(t *testing.T) {
	c := Command{Op: Delete, Client: 1 << 60, Seq: 3, Key: "schlüssel\x00", Value: "\xff"}
	b := c.Encode()
	if got, err := Decode(b); err != nil || got != c {
		t.Fatal(got, err)
	}
	if _, err := Decode(b[:len(b)-1]); err == nil {
		t.Fatal("cut command accepted")
	}
	if _, err := Decode(append(b, 0)); err == nil {
		t.Fatal("trailing byte accepted")
	}
}
