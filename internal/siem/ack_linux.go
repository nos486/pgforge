package siem

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"syscall"
	"time"
	"unsafe"
)

const siocOUTQ = 0x5411 // SIOCOUTQ == TIOCOUTQ: bytes not yet acknowledged by the peer

// waitAcked waits until the kernel send queue of a TCP connection is empty,
// that is the receiver's TCP stack acknowledged everything written so far.
func waitAcked(ctx context.Context, c net.Conn, timeout time.Duration) error {
	if tc, ok := c.(*tls.Conn); ok {
		c = tc.NetConn()
	}
	sc, ok := c.(syscall.Conn)
	if !ok {
		return nil
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return nil
	}
	deadline := time.Now().Add(timeout)
	for {
		var n int32
		var ierr syscall.Errno
		if err := raw.Control(func(fd uintptr) {
			_, _, ierr = syscall.Syscall(syscall.SYS_IOCTL, fd, siocOUTQ, uintptr(unsafe.Pointer(&n)))
		}); err != nil || ierr != 0 {
			return nil // cannot tell; the write itself succeeded
		}
		if n == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return errors.New("receiver did not acknowledge the batch in time")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}
