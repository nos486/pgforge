// Package dialer holds the controller's connections to the servers of the
// clusters. All requests share them: a connection that no request needs any
// more closes by itself, and pages of the panel give up early on a server that
// is switched off instead of waiting for it once per request.
package dialer

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"syscall"
	"time"
)

const (
	// readDial is how long a page waits for a connection. The first packet is
	// repeated after one and three seconds, so a poor link has three chances.
	readDial = 3500 * time.Millisecond
	// workDial is the same for a job, which has the time to try longer.
	workDial = 10 * time.Second
	// readAgain is how long a page waits when another port of the same server
	// just gave no answer. It is most likely switched off, but a firewall can
	// also close single ports.
	readAgain = 1500 * time.Millisecond
	// remember is how long pages do not try a server again that did not answer.
	remember = 15 * time.Second
	// readSilence closes a connection of a page whose data the other side does
	// not confirm: the server was switched off while it was open. Jobs do not
	// have this limit, they outlast a short interruption of a poor link.
	readSilence = 8 * time.Second
)

type readKey struct{}

// Read marks the requests of ctx as the reads of a page: somebody waits for
// them, and nothing is lost when they fail.
func Read(ctx context.Context) context.Context { return context.WithValue(ctx, readKey{}, true) }

func isRead(ctx context.Context) bool { v, _ := ctx.Value(readKey{}).(bool); return v }

type failure struct {
	at  time.Time
	err error
}

// again is the error of an attempt that was not made, because the same one
// just failed. For the caller it is the same error.
type again struct{ failure }

func (e again) Error() string {
	return fmt.Sprintf("%v (tried %d seconds ago)", e.err, int(time.Since(e.at).Seconds()))
}
func (e again) Unwrap() error   { return e.err }
func (e again) Timeout() bool   { return true }
func (e again) Temporary() bool { return true }

// Transport is an http.RoundTripper with separate connections for pages and
// for jobs.
type Transport struct {
	tls        *tls.Config
	read, work *http.Transport

	mu     sync.Mutex
	silent map[string]failure // address, and host -> the last attempt that nobody answered
}

// New returns a Transport that uses cfg for every connection.
func New(cfg *tls.Config) *Transport {
	t := &Transport{tls: cfg, silent: map[string]failure{}}
	t.read = &http.Transport{TLSClientConfig: cfg, DialContext: t.dialRead, TLSHandshakeTimeout: readSilence,
		MaxIdleConnsPerHost: 4, IdleConnTimeout: 30 * time.Second}
	t.work = &http.Transport{TLSClientConfig: cfg, DialContext: t.dialWork, TLSHandshakeTimeout: 20 * time.Second,
		MaxIdleConnsPerHost: 4, IdleConnTimeout: 60 * time.Second}
	return t
}

// RoundTrip implements http.RoundTripper.
func (t *Transport) RoundTrip(r *http.Request) (*http.Response, error) {
	if isRead(r.Context()) {
		return t.read.RoundTrip(r)
	}
	return t.work.RoundTrip(r)
}

// Fresh returns a transport that opens a new connection for every request, to
// prove that new connections get through.
func (t *Transport) Fresh() http.RoundTripper {
	return &http.Transport{TLSClientConfig: t.tls, DialContext: t.dialWork, TLSHandshakeTimeout: 20 * time.Second, DisableKeepAlives: true}
}

// CloseIdleConnections closes the connections that no request uses now.
func (t *Transport) CloseIdleConnections() {
	t.read.CloseIdleConnections()
	t.work.CloseIdleConnections()
}

func (t *Transport) dialRead(ctx context.Context, network, addr string) (net.Conn, error) {
	host, _, _ := net.SplitHostPort(addr)
	timeout := readDial
	t.mu.Lock()
	f, ok := t.silent[addr]
	if time.Since(t.silent[host].at) < remember {
		timeout = readAgain
	}
	t.mu.Unlock()
	if ok && time.Since(f.at) < remember {
		return nil, again{f}
	}
	d := net.Dialer{Timeout: timeout, KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: 5 * time.Second, Interval: 2 * time.Second, Count: 3},
		Control: func(_, _ string, c syscall.RawConn) error { return limitSilence(c, readSilence) }}
	return t.dial(ctx, &d, network, addr)
}

func (t *Transport) dialWork(ctx context.Context, network, addr string) (net.Conn, error) {
	return t.dial(ctx, &net.Dialer{Timeout: workDial}, network, addr)
}

func (t *Transport) dial(ctx context.Context, d *net.Dialer, network, addr string) (net.Conn, error) {
	c, err := d.DialContext(ctx, network, addr)
	host, _, _ := net.SplitHostPort(addr)
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case err == nil:
		delete(t.silent, addr)
		delete(t.silent, host)
	case noAnswer(ctx, err):
		t.silent[addr] = failure{time.Now(), err}
		t.silent[host] = t.silent[addr]
	}
	return c, err
}

// noAnswer reports whether err means a silent server rather than a caller that
// gave up first.
func noAnswer(ctx context.Context, err error) bool { return ctx.Err() == nil && Silent(err) }

// Silent reports that the server or the way to it is gone. A refused
// connection is an answer: the server runs, and asking again costs nothing.
func Silent(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout() || errors.Is(err, syscall.EHOSTUNREACH) || errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.EHOSTDOWN)
}
