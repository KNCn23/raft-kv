package sim

import (
	"errors"
	"io"
	"math/rand/v2"
)

var errPower = errors.New("power lost")

// disk is a file that forgets what was not synced when the power goes out.
type disk struct {
	rand    *rand.Rand
	durable []byte // guaranteed to survive
	current []byte // what the running process sees

	// If positive, the power fails during the failIn-th write or sync.
	failIn int
}

func (d *disk) fails() bool {
	if d.failIn == 0 {
		return false
	}
	d.failIn--
	return d.failIn == 0
}

func (d *disk) ReadAt(p []byte, off int64) (int, error) {
	n := copy(p, d.current[min(off, int64(len(d.current))):])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (d *disk) WriteAt(p []byte, off int64) (int, error) {
	if end := off + int64(len(p)); end > int64(len(d.current)) {
		d.current = append(d.current, make([]byte, end-int64(len(d.current)))...)
	}
	copy(d.current[off:], p)
	if d.fails() {
		return 0, errPower
	}
	return len(p), nil
}

func (d *disk) Truncate(size int64) error {
	d.current = d.current[:size:size]
	return nil
}

func (d *disk) Sync() error {
	if d.fails() {
		if d.rand.IntN(2) == 0 { // synced, but nobody was told
			d.sync()
		}
		return errPower
	}
	d.sync()
	return nil
}

func (d *disk) sync() { d.durable = append([]byte(nil), d.current...) }

func (d *disk) Close() error { return nil }

// crash decides what is left of the data that was not synced. If only the
// process died, the operating system still has all of it, but a later power cut
// can take it away. After a power cut any part of it can be missing, not only
// the end.
func (d *disk) crash() {
	d.failIn = 0
	if d.rand.IntN(2) == 0 {
		return
	}
	left := append([]byte(nil), d.durable...)
	if extra := len(d.current) - len(left); extra > 0 {
		size := len(left) + d.rand.IntN(extra+1)
		if d.rand.IntN(3) == 0 {
			size = len(d.current)
		}
		holes := d.rand.IntN(2) == 0
		for i := len(left); i < size; i++ {
			left = append(left, d.current[i])
		}
		for i := len(d.durable); holes && i < size; i += 16 {
			if d.rand.IntN(3) == 0 {
				clear(left[i:min(i+16, size)])
			}
		}
	}
	d.durable = left
	d.current = append([]byte(nil), left...)
}
