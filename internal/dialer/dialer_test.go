package dialer

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// silentAddr is a local address that takes no connections: the queue of the
// listener is full, so the packets of a new connection get no answer.
func silentAddr(t *testing.T) string {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Skip(err)
	}
	t.Cleanup(func() { syscall.Close(fd) })
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Skip(err)
	}
	if err := syscall.Listen(fd, 0); err != nil {
		t.Skip(err)
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		t.Skip(err)
	}
	addr := (&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: sa.(*syscall.SockaddrInet4).Port}).String()
	for range 4 {
		c, err := net.DialTimeout("tcp", addr, 300*time.Millisecond)
		if err != nil {
			return addr
		}
		t.Cleanup(func() { c.Close() })
	}
	t.Skip("this system accepts connections to a full queue")
	return ""
}

func get(ctx context.Context, tr http.RoundTripper, url string) (time.Duration, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	start := time.Now()
	resp, err := (&http.Client{Transport: tr}).Do(req)
	if err == nil {
		resp.Body.Close()
	}
	return time.Since(start), err
}

func TestPagesDoNotWaitTwiceForASilentServer(t *testing.T) {
	addr := silentAddr(t)
	tr := New(nil)
	page := Read(context.Background())
	if d, err := get(page, tr, "http://"+addr); err == nil || d > readDial+2*time.Second {
		t.Fatalf("first page: %v after %v", err, d)
	}
	d, err := get(page, tr, "http://"+addr)
	if err == nil || d > 200*time.Millisecond || !strings.Contains(err.Error(), "seconds ago") || !Silent(err) {
		t.Fatalf("second page: %v after %v", err, d)
	}
	// Another port of the same server gets a short try of its own.
	if d, err := get(page, tr, "http://"+silentAddr(t)); err == nil || d > readAgain+500*time.Millisecond || strings.Contains(err.Error(), "ago") {
		t.Fatalf("other port: %v after %v", err, d)
	}
	// A job does not rely on what a page saw.
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if d, _ := get(ctx, tr, "http://"+addr); d < 400*time.Millisecond {
		t.Fatalf("the job gave up after %v", d)
	}
}

func TestRefusedConnectionIsNotRemembered(t *testing.T) {
	ts := httptest.NewServer(http.NotFoundHandler())
	url := ts.URL
	ts.Close()
	tr := New(nil)
	for range 2 {
		if _, err := get(Read(context.Background()), tr, url); err == nil || strings.Contains(err.Error(), "ago") {
			t.Fatal(err)
		}
	}
}

func TestSharedConnections(t *testing.T) {
	var opened atomic.Int32
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	ts.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			opened.Add(1)
		}
	}
	ts.Start()
	defer ts.Close()
	tr := New(nil)
	for range 20 {
		if _, err := get(Read(context.Background()), tr, ts.URL); err != nil {
			t.Fatal(err)
		}
	}
	if n := opened.Load(); n != 1 {
		t.Fatalf("20 requests opened %d connections", n)
	}
	for range 3 {
		if _, err := get(context.Background(), tr.Fresh(), ts.URL); err != nil {
			t.Fatal(err)
		}
	}
	if n := opened.Load(); n != 4 {
		t.Fatalf("3 checks with new connections opened %d", n-1)
	}
}
