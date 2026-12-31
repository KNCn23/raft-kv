// Package enc holds the few helpers that the binary formats share.
package enc

import (
	"encoding/binary"
	"errors"
)

var ErrFormat = errors.New("malformed data")

func U64(b []byte, v uint64) []byte { return binary.BigEndian.AppendUint64(b, v) }

func Bytes(b, v []byte) []byte {
	b = binary.BigEndian.AppendUint32(b, uint32(len(v)))
	return append(b, v...)
}

// Reader decodes from B. After the first error every read returns zero.
type Reader struct {
	B   []byte
	Err error
}

func (r *Reader) take(n int) []byte {
	if r.Err != nil || n < 0 || n > len(r.B) {
		r.Err = ErrFormat
		return nil
	}
	v := r.B[:n:n]
	r.B = r.B[n:]
	return v
}

func (r *Reader) U8() byte {
	if v := r.take(1); v != nil {
		return v[0]
	}
	return 0
}

func (r *Reader) U32() uint32 {
	if v := r.take(4); v != nil {
		return binary.BigEndian.Uint32(v)
	}
	return 0
}

func (r *Reader) U64() uint64 {
	if v := r.take(8); v != nil {
		return binary.BigEndian.Uint64(v)
	}
	return 0
}

// Bytes returns a slice of B, not a copy.
func (r *Reader) Bytes() []byte { return r.take(int(r.U32())) }

// Done reports an error if decoding failed or left bytes behind.
func (r *Reader) Done() error {
	if r.Err == nil && len(r.B) != 0 {
		r.Err = ErrFormat
	}
	return r.Err
}
