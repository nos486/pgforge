package siem

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// SyslogConfig configures the RFC 5424 syslog sink.
type SyslogConfig struct {
	// URL is tls://host:6514 (RFC 5425, TCP+TLS), tcp://host:601 (RFC 6587
	// octet counting) or udp://host:514 (RFC 5426).
	URL string
	// CAFile verifies the server (default: system roots). CertFile/KeyFile
	// give a client certificate for mutual TLS. ServerName overrides the name
	// checked in the server certificate.
	CAFile, CertFile, KeyFile, ServerName string
	// Facility name (default authpriv). Entries are sent with severity notice.
	Facility string
	// Hostname and AppName of the HEADER (default os.Hostname, "pgforge").
	Hostname, AppName string
	// MaxUDP caps one UDP datagram (default 8192 bytes); longer details are
	// cut and marked truncated="1". Stream transports send whole entries.
	MaxUDP int
	// DialTimeout and AckTimeout (how long to wait for the receiver to take
	// the bytes of a batch off the wire) default to 10s.
	DialTimeout, AckTimeout time.Duration
}

var facilities = map[string]int{
	"kern": 0, "user": 1, "mail": 2, "daemon": 3, "auth": 4, "syslog": 5, "lpr": 6, "news": 7,
	"uucp": 8, "cron": 9, "authpriv": 10, "ftp": 11, "ntp": 12, "security": 13, "console": 14,
	"local0": 16, "local1": 17, "local2": 18, "local3": 19, "local4": 20, "local5": 21, "local6": 22, "local7": 23,
}

const severityNotice = 5

// sdID is the structured-data id. 32473 is the private enterprise number
// reserved for examples (RFC 5612); SIEM parsers match on the "audit@" name.
const sdID = "audit@32473"

// Syslog is the syslog sink.
type Syslog struct {
	cfg    SyslogConfig
	scheme string
	addr   string
	tls    *tls.Config
	pri    int
	conn   net.Conn
}

// NewSyslog checks the configuration and loads the TLS material. It does not
// connect yet.
func NewSyslog(cfg SyslogConfig) (*Syslog, error) {
	u, err := url.Parse(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("syslog url: %w", err)
	}
	s := &Syslog{cfg: cfg, scheme: strings.ToLower(u.Scheme), addr: u.Host}
	if s.scheme == "tcp+tls" {
		s.scheme = "tls"
	}
	if u.Port() == "" {
		port := map[string]string{"tls": "6514", "tcp": "601", "udp": "514"}[s.scheme]
		if port != "" {
			s.addr = net.JoinHostPort(u.Hostname(), port)
		}
	}
	switch s.scheme {
	case "tls", "tcp", "udp":
	default:
		return nil, fmt.Errorf("syslog url %q: scheme must be tls, tcp or udp", cfg.URL)
	}
	if u.Hostname() == "" {
		return nil, fmt.Errorf("syslog url %q: no host", cfg.URL)
	}
	if cfg.Facility == "" {
		cfg.Facility = "authpriv"
	}
	f, ok := facilities[strings.ToLower(cfg.Facility)]
	if !ok {
		return nil, fmt.Errorf("unknown syslog facility %q", cfg.Facility)
	}
	s.pri = f*8 + severityNotice
	if s.scheme == "tls" {
		tc := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.ServerName}
		if tc.ServerName == "" {
			tc.ServerName = u.Hostname()
		}
		if cfg.CAFile != "" {
			b, err := os.ReadFile(cfg.CAFile)
			if err != nil {
				return nil, err
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(b) {
				return nil, fmt.Errorf("%s: no certificate found", cfg.CAFile)
			}
			tc.RootCAs = pool
		}
		if cfg.CertFile != "" || cfg.KeyFile != "" {
			c, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
			if err != nil {
				return nil, fmt.Errorf("syslog client certificate: %w", err)
			}
			tc.Certificates = []tls.Certificate{c}
		}
		s.tls = tc
	} else if cfg.CAFile != "" || cfg.CertFile != "" {
		return nil, errors.New("syslog CA or client certificate given for a non-TLS url; use tls://")
	}
	if s.cfg.Hostname == "" {
		s.cfg.Hostname, _ = os.Hostname()
	}
	if s.cfg.AppName == "" {
		s.cfg.AppName = "pgforge"
	}
	if s.cfg.MaxUDP <= 0 {
		s.cfg.MaxUDP = 8192
	}
	if s.cfg.DialTimeout <= 0 {
		s.cfg.DialTimeout = 10 * time.Second
	}
	if s.cfg.AckTimeout <= 0 {
		s.cfg.AckTimeout = 10 * time.Second
	}
	return s, nil
}

// Name implements Sink.
func (s *Syslog) Name() string { return "syslog" }

// Target implements Sink.
func (s *Syslog) Target() string { return s.scheme + "://" + s.addr }

// Close implements Sink.
func (s *Syslog) Close() error {
	if s.conn == nil {
		return nil
	}
	err := s.conn.Close()
	s.conn = nil
	return err
}

func (s *Syslog) dial(ctx context.Context) error {
	if s.conn != nil {
		return nil
	}
	d := &net.Dialer{Timeout: s.cfg.DialTimeout, KeepAlive: 30 * time.Second}
	var c net.Conn
	var err error
	switch s.scheme {
	case "tls":
		td := &tls.Dialer{NetDialer: d, Config: s.tls}
		c, err = td.DialContext(ctx, "tcp", s.addr)
	case "tcp":
		c, err = d.DialContext(ctx, "tcp", s.addr)
	default:
		c, err = d.DialContext(ctx, "udp", s.addr)
	}
	if err != nil {
		return fmt.Errorf("connect %s: %w", s.Target(), err)
	}
	s.conn = c
	return nil
}

// Write implements Sink. Stream transports write the whole batch, then wait
// until the receiver's TCP stack has acknowledged every byte (Linux), so the
// cursor only moves past entries that left this host.
func (s *Syslog) Write(ctx context.Context, recs []Record) (int, error) {
	if err := s.dial(ctx); err != nil {
		return 0, err
	}
	if s.scheme == "udp" {
		for i, r := range recs {
			msg, err := s.Format(r, s.cfg.MaxUDP)
			if err != nil {
				return i, err
			}
			_ = s.conn.SetWriteDeadline(time.Now().Add(s.cfg.DialTimeout))
			if _, err := s.conn.Write(msg); err != nil {
				return i, fmt.Errorf("send to %s: %w", s.Target(), err)
			}
		}
		return len(recs), nil
	}
	var buf bytes.Buffer
	for _, r := range recs {
		msg, err := s.Format(r, 0)
		if err != nil {
			return 0, err
		}
		// RFC 6587 / RFC 5425 octet counting: "MSG-LEN SP SYSLOG-MSG".
		buf.WriteString(strconv.Itoa(len(msg)))
		buf.WriteByte(' ')
		buf.Write(msg)
	}
	_ = s.conn.SetWriteDeadline(time.Now().Add(s.cfg.AckTimeout))
	if _, err := s.conn.Write(buf.Bytes()); err != nil {
		return 0, fmt.Errorf("send to %s: %w", s.Target(), err)
	}
	if err := waitAcked(ctx, s.conn, s.cfg.AckTimeout); err != nil {
		return 0, fmt.Errorf("send to %s: %w", s.Target(), err)
	}
	if err := s.peerOpen(); err != nil {
		return 0, fmt.Errorf("send to %s: %w", s.Target(), err)
	}
	return len(recs), nil
}

// peerOpen checks that the receiver did not close or reset the connection: a
// reset empties the send queue too, and the bytes in it are lost. Syslog
// receivers never send data, so a short read must time out.
func (s *Syslog) peerOpen() error {
	_ = s.conn.SetReadDeadline(time.Now().Add(5 * time.Millisecond))
	defer s.conn.SetReadDeadline(time.Time{})
	var b [512]byte
	_, err := s.conn.Read(b[:])
	var ne net.Error
	if err == nil || (errors.As(err, &ne) && ne.Timeout()) {
		return nil
	}
	return fmt.Errorf("receiver closed the connection: %w", err)
}

// Format renders one RFC 5424 message. The MSG is the record as JSON with a
// UTF-8 BOM; the structured data repeats the fields SIEM rules filter on.
// maxLen > 0 cuts the detail so the message fits.
func (s *Syslog) Format(r Record, maxLen int) ([]byte, error) {
	ts := r.TS
	if t, err := time.Parse(time.RFC3339Nano, r.TS); err == nil {
		ts = t.UTC().Format("2006-01-02T15:04:05.000000Z07:00")
	}
	build := func(rec Record, truncated bool) ([]byte, error) {
		body, err := rec.marshal()
		if err != nil {
			return nil, err
		}
		var b bytes.Buffer
		fmt.Fprintf(&b, "<%d>1 %s %s %s %d audit [%s", s.pri, ts, headerField(s.cfg.Hostname, 255), headerField(s.cfg.AppName, 48), os.Getpid(), sdID)
		param := func(k, v string) { fmt.Fprintf(&b, " %s=\"%s\"", k, sdEscape(v)) }
		param("id", strconv.FormatInt(rec.ID, 10))
		param("actor", rec.Actor)
		param("action", rec.Action)
		param("target", rec.Target)
		param("hash", rec.Hash)
		param("prev", rec.PrevHash)
		param("chain", rec.Chain)
		if truncated {
			param("truncated", "1")
		}
		b.WriteString("] \xef\xbb\xbf")
		b.Write(body)
		return b.Bytes(), nil
	}
	msg, err := build(r, false)
	if err != nil || maxLen <= 0 || len(msg) <= maxLen {
		return msg, err
	}
	cut := r
	over := len(msg) - maxLen
	d := []byte(r.Detail)
	keep := max(len(d)-over-len(" ...[truncated]")-16, 0) // JSON escaping may grow it
	for keep > 0 && keep < len(d) && d[keep]&0xC0 == 0x80 {
		keep-- // do not cut inside a UTF-8 sequence
	}
	cut.Detail = string(d[:keep]) + " ...[truncated]"
	msg, err = build(cut, true)
	if err == nil && len(msg) > maxLen {
		msg = msg[:maxLen]
	}
	return msg, err
}

// headerField makes a HEADER field: printable US-ASCII without spaces, or "-".
func headerField(v string, n int) string {
	b := make([]byte, 0, len(v))
	for i := 0; i < len(v) && len(b) < n; i++ {
		if c := v[i]; c > 32 && c < 127 {
			b = append(b, c)
		}
	}
	if len(b) == 0 {
		return "-"
	}
	return string(b)
}

// sdEscape escapes a PARAM-VALUE (RFC 5424 §6.3.3).
func sdEscape(v string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, `]`, `\]`)
	return r.Replace(v)
}
