//go:build !linux

package siem

import (
	"context"
	"net"
	"time"
)

// waitAcked is a no-op where the send queue cannot be read.
func waitAcked(context.Context, net.Conn, time.Duration) error { return nil }
