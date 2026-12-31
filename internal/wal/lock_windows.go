package wal

import (
	"io"
	"os"
	"syscall"
)

// lockFile opens path without sharing it. Windows closes it when the process
// ends, however that happens.
func lockFile(path string) (io.Closer, error) {
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	h, err := syscall.CreateFile(name, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil,
		syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		const sharingViolation = syscall.Errno(32)
		if err == sharingViolation {
			return nil, ErrInUse
		}
		return nil, err
	}
	return os.NewFile(uintptr(h), path), nil
}
