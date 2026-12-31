// Package wal stores a node's term, vote and log in one append-only file.
//
// Every Save is one checksummed record, synced before Save returns. Only the
// last record can therefore be damaged by a power cut. Open drops such a
// record, but refuses a file that is damaged anywhere else: silently losing
// entries that this node has acknowledged would break Raft's guarantees.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"runtime"

	"github.com/KNCn23/raft-kv/internal/enc"
	"github.com/KNCn23/raft-kv/internal/raft"
)

// File is the part of *os.File that the log needs. Tests replace it with a
// disk that loses power.
type File interface {
	io.ReaderAt
	io.WriterAt
	Truncate(size int64) error
	Sync() error
	Close() error
}

var ErrCorrupt = errors.New("log file is corrupt")

const (
	magic = "raftkv 1"
	// A record is: body length, body checksum, header checksum, body. The
	// header checksum covers the record's offset, so old bytes or client data
	// that look like a record are not mistaken for one.
	headerSize = 12
	firstSize  = headerSize + 16 // the first record: magic and node ID
)

var table = crc32.MakeTable(crc32.Castagnoli)

type Log struct {
	// Dropped is the size of the damaged last record that Open removed.
	Dropped int64

	f    File
	size int64
	err  error
	lock io.Closer // set by OpenDir
}

func headerSum(header []byte, off int64) uint32 {
	var b [16]byte
	copy(b[:8], header)
	binary.BigEndian.PutUint64(b[8:], uint64(off))
	return crc32.Checksum(b[:], table)
}

func record(body []byte, off int64) []byte {
	b := make([]byte, headerSize, headerSize+len(body))
	binary.BigEndian.PutUint32(b[0:], uint32(len(body)))
	binary.BigEndian.PutUint32(b[4:], crc32.Checksum(body, table))
	binary.BigEndian.PutUint32(b[8:], headerSum(b, off))
	return append(b, body...)
}

// parse returns the body of the record at off. header says whether at least
// the record's header is intact; end is only valid if it is.
func parse(data []byte, off int64) (body []byte, end int64, header, ok bool) {
	b := data[off:]
	if len(b) < headerSize || binary.BigEndian.Uint32(b[8:]) != headerSum(b[:8], off) {
		return nil, 0, false, false
	}
	n := int64(binary.BigEndian.Uint32(b))
	end = off + headerSize + n
	if end > int64(len(data)) {
		return nil, end, true, false
	}
	body = b[headerSize : headerSize+n]
	return body, end, true, crc32.Checksum(body, table) == binary.BigEndian.Uint32(b[4:])
}

// torn reports whether the damaged record at off can be explained by a write
// that was cut short, which means that nothing was ever written after it.
func torn(data []byte, off int64) bool {
	if _, end, header, _ := parse(data, off); header {
		return end >= int64(len(data))
	}
	for i := off + 1; i+headerSize <= int64(len(data)); i++ {
		if _, _, _, ok := parse(data, i); ok {
			return false
		}
	}
	return true
}

// ErrInUse means that another process has the log open.
var ErrInUse = errors.New("the directory is in use by another process")

// OpenDir opens the log in dir and creates both if necessary. It keeps other
// processes out until the log is closed.
func OpenDir(dir string, id uint64) (_ *Log, _ raft.State, _ []raft.Entry, err error) {
	var open []io.Closer
	defer func() {
		if err != nil {
			for _, c := range open {
				c.Close()
			}
		}
	}()
	created, err := makeDir(dir)
	if err != nil {
		return nil, raft.State{}, nil, err
	}
	lock, err := lockFile(filepath.Join(dir, "lock"))
	if err != nil {
		return nil, raft.State{}, nil, fmt.Errorf("%s: %w", dir, err)
	}
	open = append(open, lock)
	f, err := os.OpenFile(filepath.Join(dir, "raft.log"), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, raft.State{}, nil, err
	}
	open = append(open, f)
	info, err := f.Stat()
	if err != nil {
		return nil, raft.State{}, nil, err
	}
	l, state, entries, err := Open(f, info.Size(), id)
	if err != nil {
		return nil, raft.State{}, nil, fmt.Errorf("%s: %w", f.Name(), err)
	}
	l.lock = lock
	// Make the directory entries durable too. Windows has no equivalent.
	if runtime.GOOS != "windows" {
		for _, d := range created {
			if err := syncDir(d); err != nil {
				return nil, raft.State{}, nil, err
			}
		}
	}
	return l, state, entries, nil
}

// makeDir creates dir with all its parents. It returns the directories whose
// contents may have changed: dir, its parent, and every one above that did not
// exist yet or holds a new directory.
func makeDir(dir string) ([]string, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	changed := []string{dir}
	for d := dir; ; {
		_, err := os.Stat(d)
		parent := filepath.Dir(d)
		if parent == d || err == nil && d != dir {
			break
		}
		changed = append(changed, parent)
		d = parent
	}
	return changed, os.MkdirAll(dir, 0o755)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Open reads the log of node id from f, which holds size bytes.
func Open(f File, size int64, id uint64) (*Log, raft.State, []raft.Entry, error) {
	var state raft.State
	var entries []raft.Entry
	fail := func(err error) (*Log, raft.State, []raft.Entry, error) {
		return nil, raft.State{}, nil, err
	}
	data := make([]byte, size)
	if size > 0 {
		if _, err := f.ReadAt(data, 0); err != nil && err != io.EOF {
			return fail(err)
		}
	}
	l := &Log{f: f}
	first := enc.U64([]byte(magic), id)
	for l.size < size {
		body, end, _, ok := parse(data, l.size)
		if !ok {
			if l.size == 0 && size > firstSize || !torn(data, l.size) {
				return fail(fmt.Errorf("%w at byte %d", ErrCorrupt, l.size))
			}
			break
		}
		if l.size == 0 {
			if len(body) != len(first) || string(body[:len(magic)]) != magic {
				return fail(fmt.Errorf("%w: unknown format", ErrCorrupt))
			}
			if string(body) != string(first) {
				return fail(errors.New("log file belongs to another node"))
			}
		} else {
			r := enc.Reader{B: body}
			state = raft.State{Term: r.U64(), Vote: r.U64()}
			added := raft.ReadEntries(&r)
			if err := r.Done(); err != nil {
				return fail(fmt.Errorf("%w at byte %d", ErrCorrupt, l.size))
			}
			for _, e := range added {
				if e.Index == 0 || e.Index > uint64(len(entries))+1 {
					return fail(fmt.Errorf("%w: gap before entry %d", ErrCorrupt, e.Index))
				}
				entries = append(entries[:e.Index-1], e)
			}
		}
		l.size = end
	}
	if l.size < size {
		l.Dropped = size - l.size
		if err := f.Truncate(l.size); err != nil {
			return fail(err)
		}
	}
	// A process that was killed can leave records that were written but never
	// synced. They look saved, so they have to be before anyone relies on them.
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if l.size == 0 {
		if err := l.write(first); err != nil {
			return fail(err)
		}
	}
	return l, state, entries, nil
}

// Save makes state and entries durable. Entries replace everything stored from
// their first index on. After an error the state of the file is unknown and
// every later Save fails: retrying a failed sync can report success for data
// that was lost.
func (l *Log) Save(state raft.State, entries []raft.Entry) error {
	b := enc.U64(nil, state.Term)
	b = enc.U64(b, state.Vote)
	return l.write(raft.AppendEntries(b, entries))
}

func (l *Log) write(body []byte) error {
	if l.err != nil {
		return l.err
	}
	b := record(body, l.size)
	if _, l.err = l.f.WriteAt(b, l.size); l.err != nil {
		return l.err
	}
	if l.err = l.f.Sync(); l.err != nil {
		return l.err
	}
	l.size += int64(len(b))
	return nil
}

func (l *Log) Close() error {
	err := l.f.Close()
	if l.lock != nil {
		err = errors.Join(err, l.lock.Close())
	}
	return err
}
