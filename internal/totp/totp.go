// Package totp implements RFC 6238 time-based one-time passwords (SHA-1,
// 30-second steps, 6 digits), the form every authenticator app reads. It
// works offline: no QR service is needed, the otpauth URI is shown as text.
package totp

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"crypto/subtle"
	"encoding/base32"
	"encoding/binary"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// Step is the RFC 6238 time step.
const Step = 30 * time.Second

var b32 = base32.StdEncoding.WithPadding(base32.NoPadding)

// NewSecret returns 20 random bytes.
func NewSecret() ([]byte, error) {
	b := make([]byte, 20)
	_, err := rand.Read(b)
	return b, err
}

// Base32 is the secret as authenticator apps expect it.
func Base32(secret []byte) string { return b32.EncodeToString(secret) }

// URI is the otpauth:// URI for an authenticator app.
func URI(issuer, account string, secret []byte) string {
	v := url.Values{}
	v.Set("secret", Base32(secret))
	v.Set("issuer", issuer)
	v.Set("algorithm", "SHA1")
	v.Set("digits", "6")
	v.Set("period", "30")
	return "otpauth://totp/" + url.PathEscape(issuer+":"+account) + "?" + v.Encode()
}

// Code returns the code for the step that contains t.
func Code(secret []byte, t time.Time) string {
	return code(secret, uint64(t.Unix())/uint64(Step/time.Second))
}

func code(secret []byte, counter uint64) string {
	var msg [8]byte
	binary.BigEndian.PutUint64(msg[:], counter)
	m := hmac.New(sha1.New, secret)
	m.Write(msg[:])
	sum := m.Sum(nil)
	off := sum[len(sum)-1] & 0x0f
	v := binary.BigEndian.Uint32(sum[off:off+4]) & 0x7fffffff
	return fmt.Sprintf("%06d", v%1_000_000)
}

// Verify accepts the code of the current step or one step either side
// (clock drift), and returns the matched step so a caller can refuse reuse.
func Verify(secret []byte, c string, t time.Time) (uint64, bool) {
	c = strings.TrimSpace(strings.ReplaceAll(c, " ", ""))
	if len(c) != 6 {
		return 0, false
	}
	now := uint64(t.Unix()) / uint64(Step/time.Second)
	for _, s := range []uint64{now, now - 1, now + 1} {
		if subtle.ConstantTimeCompare([]byte(code(secret, s)), []byte(c)) == 1 {
			return s, true
		}
	}
	return 0, false
}
