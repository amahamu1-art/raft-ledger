//go:build !unix

package wal

import (
	"errors"
	"os"
)

// lock refuses, because without a lock two servers could write to one log. The
// browser demo is built this way too, but it uses a simulated disk.
func lock(*os.File) error { return errors.New("file locking is not supported on this system") }
