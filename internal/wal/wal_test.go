package wal

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/KNCn23/raft-kv/internal/raft"
)

func entry(index, term uint64, data string) raft.Entry {
	return raft.Entry{Index: index, Term: term, Data: []byte(data)}
}

// write creates a log of three saves and returns the size after each.
func write(t *testing.T, dir string) (path string, sizes []int64) {
	t.Helper()
	l, _, _, err := OpenDir(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for _, save := range []func() error{
		func() error { return l.Save(raft.State{Term: 1, Vote: 2}, nil) },
		func() error {
			return l.Save(raft.State{Term: 1, Vote: 2}, []raft.Entry{entry(1, 1, "a"), entry(2, 1, "b")})
		},
		func() error { return l.Save(raft.State{Term: 3}, []raft.Entry{entry(2, 3, "c")}) },
	} {
		if err := save(); err != nil {
			t.Fatal(err)
		}
		sizes = append(sizes, l.size)
	}
	return filepath.Join(dir, "raft.log"), sizes
}

func TestReopen(t *testing.T) {
	dir := t.TempDir()
	write(t, dir)
	for range 2 {
		l, state, entries, err := OpenDir(dir, 1)
		if err != nil {
			t.Fatal(err)
		}
		l.Close()
		if want := []raft.Entry{entry(1, 1, "a"), entry(2, 3, "c")}; state != (raft.State{Term: 3}) || !reflect.DeepEqual(entries, want) {
			t.Fatalf("%+v %+v", state, entries)
		}
	}
	if _, _, _, err := OpenDir(dir, 2); err == nil {
		t.Fatal("node 2 accepted the log of node 1")
	}
}

func TestEveryCut(t *testing.T) {
	path, sizes := write(t, t.TempDir())
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for cut := range len(full) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "raft.log"), full[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		l, state, entries, err := OpenDir(dir, 1)
		if err != nil {
			t.Fatalf("cut at %d: %v", cut, err)
		}
		var want raft.State
		count := 0
		if int64(cut) >= sizes[0] {
			want = raft.State{Term: 1, Vote: 2}
		}
		if int64(cut) >= sizes[1] {
			count = 2
		}
		if state != want || len(entries) != count {
			t.Fatalf("cut at %d: %+v %+v", cut, state, entries)
		}
		// The repaired file has to be usable.
		if err := l.Save(raft.State{Term: 9}, []raft.Entry{entry(uint64(count+1), 9, "new")}); err != nil {
			t.Fatal(err)
		}
		l.Close()
		l, state, entries, err = OpenDir(dir, 1)
		if err != nil || state.Term != 9 || len(entries) != count+1 {
			t.Fatalf("cut at %d, second start: %+v %+v %v", cut, state, entries, err)
		}
		l.Close()
	}
}

// Damage before the last record is not a torn write. Dropping the rest would
// forget entries that this node has acknowledged.
func TestDamageInTheMiddleIsRefused(t *testing.T) {
	path, sizes := write(t, t.TempDir())
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := range full {
		dir := t.TempDir()
		b := append([]byte(nil), full...)
		b[i] ^= 0x40
		if err := os.WriteFile(filepath.Join(dir, "raft.log"), b, 0o644); err != nil {
			t.Fatal(err)
		}
		l, _, entries, err := OpenDir(dir, 1)
		if l != nil {
			l.Close()
		}
		if int64(i) < sizes[1] {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("damage at %d: %v", i, err)
			}
		} else if err != nil || len(entries) != 2 || entries[1].Term != 1 {
			t.Fatalf("damage at %d in the last record: %+v %v", i, entries, err)
		}
	}
}

type brokenFile struct {
	File
	fail bool
}

func (f *brokenFile) Sync() error {
	if f.fail {
		return errors.New("disk error")
	}
	return f.File.Sync()
}

func TestNoSaveAfterAFailedOne(t *testing.T) {
	file, err := os.Create(filepath.Join(t.TempDir(), "raft.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	f := &brokenFile{File: file}
	l, _, _, err := Open(f, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	f.fail = true
	if l.Save(raft.State{Term: 1}, nil) == nil {
		t.Fatal("the error was swallowed")
	}
	f.fail = false
	if l.Save(raft.State{Term: 1}, nil) == nil {
		t.Fatal("saved after a failed sync")
	}
}

func TestOneProcessPerDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "not", "there", "yet")
	first, _, _, err := OpenDir(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := OpenDir(dir, 1); !errors.Is(err, ErrInUse) {
		t.Fatalf("opened twice: %v", err)
	}
	first.Close()
	again, _, _, err := OpenDir(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	again.Close()
}
