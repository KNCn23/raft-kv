package raft

import (
	"github.com/KNCn23/raft-kv/internal/enc"
)

// AppendEntries appends the binary form of entries to b.
func AppendEntries(b []byte, entries []Entry) []byte {
	b = enc.U64(b, uint64(len(entries)))
	for _, e := range entries {
		b = enc.U64(b, e.Index)
		b = enc.U64(b, e.Term)
		b = enc.Bytes(b, e.Data)
	}
	return b
}

// ReadEntries decodes what AppendEntries wrote.
func ReadEntries(r *enc.Reader) []Entry {
	count := r.U64()
	if count > uint64(len(r.B)/20) { // an entry takes at least 20 bytes
		r.Err = enc.ErrFormat
		return nil
	}
	var entries []Entry
	for range count {
		e := Entry{Index: r.U64(), Term: r.U64(), Data: r.Bytes()}
		entries = append(entries, e)
	}
	return entries
}

// AppendMessage appends the binary form of m to b.
func AppendMessage(b []byte, m Message) []byte {
	reject := byte(0)
	if m.Reject {
		reject = 1
	}
	b = append(b, byte(m.Type), reject)
	for _, v := range [...]uint64{m.From, m.To, m.Term, m.Index, m.LogTerm, m.Commit, m.Hint, m.Seq} {
		b = enc.U64(b, v)
	}
	return AppendEntries(b, m.Entries)
}

// ReadMessage decodes what AppendMessage wrote.
func ReadMessage(r *enc.Reader) Message {
	m := Message{Type: MessageType(r.U8()), Reject: r.U8() == 1}
	for _, v := range [...]*uint64{&m.From, &m.To, &m.Term, &m.Index, &m.LogTerm, &m.Commit, &m.Hint, &m.Seq} {
		*v = r.U64()
	}
	m.Entries = ReadEntries(r)
	return m
}
