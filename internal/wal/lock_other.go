//go:build !(windows || linux || darwin || freebsd || netbsd || openbsd || dragonfly)

package wal

import (
	"errors"
	"io"
)

func lockFile(string) (io.Closer, error) { return nil, errors.ErrUnsupported }
