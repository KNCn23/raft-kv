//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package wal

import (
	"io"
	"os"
	"syscall"
)

// lockFile takes a lock that the kernel releases when the process ends,
// however that happens.
func lockFile(path string) (io.Closer, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if err == syscall.EWOULDBLOCK {
			return nil, ErrInUse
		}
		return nil, err
	}
	return f, nil
}
