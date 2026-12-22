//go:build !linux

package dialer

import (
	"syscall"
	"time"
)

func limitSilence(syscall.RawConn, time.Duration) error { return nil }
