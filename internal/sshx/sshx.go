// Package sshx is the SSH transport PGForge uses only for bootstrap and
// break-glass repair (plan §1, §1b.3). Host keys are pinned: the first
// connection records the fingerprint (shown in the Plan and stored), later
// connections must match it.
package sshx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"strings"
	"time"

	"golang.org/x/crypto/ssh"
)

// Remote runs commands on a server. Commands are passed to the remote shell,
// so every dynamic value must go through Quote.
type Remote interface {
	Run(ctx context.Context, cmd string, stdin []byte) (stdout string, err error)
	Close() error
}

// Config describes how to reach a server.
type Config struct {
	Addr string // host:port
	User string
	// Signer is the private key used to log in.
	Signer ssh.Signer
	// Password logs in with a password, alone or after the key (first setup
	// from the panel, where a server may not have a key yet).
	Password string
	// HostKey is the expected SHA256 fingerprint ("SHA256:..."). Empty means
	// trust on first use: the key is accepted and returned in Client.HostKey.
	HostKey string
	Timeout time.Duration
}

// Client is an SSH connection. Commands run through "sudo -n" unless the user is root.
type Client struct {
	conn    *ssh.Client
	sudo    bool
	HostKey string
}

// ErrHostKeyMismatch means the server's key differs from the pinned one.
var ErrHostKeyMismatch = errors.New("ssh: host key does not match the recorded fingerprint")

// LoadKey reads a private key file.
func LoadKey(path string) (ssh.Signer, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ssh.ParsePrivateKey(b)
}

// Dial connects and authenticates.
func Dial(ctx context.Context, cfg Config) (*Client, error) {
	if cfg.Timeout == 0 {
		cfg.Timeout = 15 * time.Second
	}
	c := &Client{sudo: cfg.User != "root"}
	cc := &ssh.ClientConfig{
		User: cfg.User,
		Auth: authMethods(cfg),
		HostKeyCallback: func(_ string, _ net.Addr, key ssh.PublicKey) error {
			fp := ssh.FingerprintSHA256(key)
			if cfg.HostKey != "" && fp != cfg.HostKey {
				return fmt.Errorf("%w: got %s, recorded %s", ErrHostKeyMismatch, fp, cfg.HostKey)
			}
			c.HostKey = fp
			return nil
		},
		Timeout: cfg.Timeout,
	}
	d := net.Dialer{Timeout: cfg.Timeout}
	nc, err := d.DialContext(ctx, "tcp", cfg.Addr)
	if err != nil {
		return nil, err
	}
	sc, chans, reqs, err := ssh.NewClientConn(nc, cfg.Addr, cc)
	if err != nil {
		nc.Close()
		return nil, err
	}
	c.conn = ssh.NewClient(sc, chans, reqs)
	return c, nil
}

func authMethods(cfg Config) []ssh.AuthMethod {
	var m []ssh.AuthMethod
	if cfg.Signer != nil {
		m = append(m, ssh.PublicKeys(cfg.Signer))
	}
	if cfg.Password != "" {
		m = append(m, ssh.Password(cfg.Password))
	}
	return m
}

// ParseKey reads a private key from memory (OpenSSH or PEM, not encrypted).
func ParseKey(pem []byte) (ssh.Signer, error) {
	return ssh.ParsePrivateKey(pem)
}

// RunError carries the remote exit status and stderr.
type RunError struct {
	Cmd    string
	Status int
	Stderr string
}

func (e *RunError) Error() string {
	return fmt.Sprintf("remote command failed (exit %d): %s: %s", e.Status, e.Cmd, strings.TrimSpace(e.Stderr))
}

// Run executes cmd with sudo when needed.
func (c *Client) Run(ctx context.Context, cmd string, stdin []byte) (string, error) {
	if stdin == nil {
		return c.Stream(ctx, cmd, nil)
	}
	return c.Stream(ctx, cmd, bytes.NewReader(stdin))
}

// Stream is Run with standard input read as the command takes it.
func (c *Client) Stream(ctx context.Context, cmd string, stdin io.Reader) (string, error) {
	s, err := c.conn.NewSession()
	if err != nil {
		return "", err
	}
	defer s.Close()
	var out, errb bytes.Buffer
	s.Stdout, s.Stderr = &out, &errb
	if stdin != nil {
		s.Stdin = stdin
	}
	full := cmd
	if c.sudo {
		full = "sudo -n sh -c " + Quote(cmd)
	}
	done := make(chan error, 1)
	go func() { done <- s.Run(full) }()
	select {
	case <-ctx.Done():
		_ = s.Signal(ssh.SIGKILL)
		return out.String(), ctx.Err()
	case err := <-done:
		if err != nil {
			var ee *ssh.ExitError
			if errors.As(err, &ee) {
				return out.String(), &RunError{Cmd: cmd, Status: ee.ExitStatus(), Stderr: errb.String()}
			}
			return out.String(), err
		}
		return out.String(), nil
	}
}

// Close closes the connection.
func (c *Client) Close() error { return c.conn.Close() }

// Quote single-quotes s for a POSIX shell.
func Quote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// Upload writes content to path atomically with the given mode and owner,
// creating the parent directory.
func Upload(ctx context.Context, r Remote, path string, content []byte, mode fs.FileMode, uid, gid int) error {
	dir := path[:strings.LastIndex(path, "/")+1]
	if dir == "" {
		dir = "."
	}
	tmp := path + ".pgforge-tmp"
	cmd := fmt.Sprintf("mkdir -p %s && umask 077 && cat > %s && chown %d:%d %s && chmod %04o %s && mv -f %s %s",
		Quote(dir), Quote(tmp), uid, gid, Quote(tmp), mode.Perm(), Quote(tmp), Quote(tmp), Quote(path))
	_, err := r.Run(ctx, cmd, content)
	return err
}
