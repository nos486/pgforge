package sshx

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"golang.org/x/crypto/ssh"
)

// testServer is a minimal in-process SSH server that runs exec requests with
// sh -c as the test user ("root" so no sudo prefix is added).
func testServer(t *testing.T, clientKey ssh.PublicKey) (addr string, hostKey ssh.Signer) {
	_, hk, _ := ed25519.GenerateKey(rand.Reader)
	hostKey, _ = ssh.NewSignerFromKey(hk)
	cfg := &ssh.ServerConfig{PublicKeyCallback: func(_ ssh.ConnMetadata, k ssh.PublicKey) (*ssh.Permissions, error) {
		if bytes.Equal(k.Marshal(), clientKey.Marshal()) {
			return nil, nil
		}
		return nil, errors.New("denied")
	}}
	cfg.AddHostKey(hostKey)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go serve(nc, cfg)
		}
	}()
	return ln.Addr().String(), hostKey
}

func serve(nc net.Conn, cfg *ssh.ServerConfig) {
	_, chans, reqs, err := ssh.NewServerConn(nc, cfg)
	if err != nil {
		return
	}
	go ssh.DiscardRequests(reqs)
	for nch := range chans {
		ch, creqs, err := nch.Accept()
		if err != nil {
			continue
		}
		go func() {
			defer ch.Close()
			for req := range creqs {
				if req.Type != "exec" {
					req.Reply(false, nil)
					continue
				}
				n := binary.BigEndian.Uint32(req.Payload[:4])
				cmd := exec.Command("sh", "-c", string(req.Payload[4:4+n]))
				cmd.Stdin, cmd.Stdout, cmd.Stderr = ch, ch, ch.Stderr()
				req.Reply(true, nil)
				status := 0
				if err := cmd.Run(); err != nil {
					status = 1
					var ee *exec.ExitError
					if errors.As(err, &ee) {
						status = ee.ExitCode()
					}
				}
				ch.SendRequest("exit-status", false, ssh.Marshal(struct{ S uint32 }{uint32(status)}))
				return
			}
		}()
	}
}

func TestDialRunUploadAndPinning(t *testing.T) {
	_, ck, _ := ed25519.GenerateKey(rand.Reader)
	signer, _ := ssh.NewSignerFromKey(ck)
	addr, hk := testServer(t, signer.PublicKey())
	ctx := context.Background()

	c, err := Dial(ctx, Config{Addr: addr, User: "root", Signer: signer})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.HostKey != ssh.FingerprintSHA256(hk.PublicKey()) {
		t.Fatalf("fingerprint %s", c.HostKey)
	}
	out, err := c.Run(ctx, "echo hello "+Quote("it's"), nil)
	if err != nil || out != "hello it's\n" {
		t.Fatalf("run: %q %v", out, err)
	}
	if _, err := c.Run(ctx, "echo oops >&2; exit 3", nil); err == nil {
		t.Fatal("expected error")
	} else {
		var re *RunError
		if !errors.As(err, &re) || re.Status != 3 || re.Stderr != "oops\n" {
			t.Fatalf("run error %#v", err)
		}
	}

	dir := t.TempDir()
	p := filepath.Join(dir, "sub", "x.conf")
	uid, gid := os.Getuid(), os.Getgid()
	if err := Upload(ctx, c, p, []byte("content'with quote"), 0o640, uid, gid); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(p)
	st, _ := os.Stat(p)
	if string(b) != "content'with quote" || st.Mode().Perm() != 0o640 {
		t.Fatalf("upload: %q %v", b, st.Mode())
	}

	h := Host{R: c}
	if fi, err := h.Stat(dir); err != nil || !fi.IsDir() {
		t.Fatal("stat dir")
	}
	if _, err := h.Stat(dir + "/nope"); err == nil {
		t.Fatal("stat missing")
	}
	if !h.LookPath("sh") || h.LookPath("definitely-not-a-binary") {
		t.Fatal("lookpath")
	}
	if es, _ := h.ReadDir(dir); len(es) != 1 || es[0].Name() != "sub" {
		t.Fatalf("readdir %v", es)
	}

	// A pinned, different fingerprint must be refused.
	if _, err := Dial(ctx, Config{Addr: addr, User: "root", Signer: signer, HostKey: "SHA256:wrong"}); !errors.Is(err, ErrHostKeyMismatch) {
		t.Fatalf("pinning: %v", err)
	}
}
