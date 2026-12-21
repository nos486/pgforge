// Package ctlbackup is the controller's own backup and restore (plan §11.15):
// an encrypted archive of the SQLite state (desired state, the full config
// history, the audit chain, encrypted secrets), the master and signing keys,
// the internal CA, the controller config and the registry tag metadata.
//
// Archives are encrypted to a recovery key: the controller keeps only the
// public half, so it can write nightly backups unattended, while the private
// half stays offline with the operators. A passphrase can be used instead for
// ad hoc archives.
package ctlbackup

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"golang.org/x/crypto/scrypt"
)

const (
	magic      = "PGFBAK1\n"
	pubPrefix  = "pgforge-recovery-pub-1:"
	privPrefix = "pgforge-recovery-key-1:"
	hkdfInfo   = "pgforge controller backup v1"

	// scrypt cost for passphrase archives (about 100 ms, 32 MiB).
	scryptN = 1 << 15
	scryptR = 8
	scryptP = 1
)

// RecoveryKey is the X25519 key pair archives are encrypted to.
type RecoveryKey struct {
	priv *ecdh.PrivateKey
	pub  *ecdh.PublicKey
}

// GenerateRecoveryKey creates a new key pair.
func GenerateRecoveryKey() (*RecoveryKey, error) {
	k, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	return &RecoveryKey{priv: k, pub: k.PublicKey()}, nil
}

// Public returns the public half only.
func (k *RecoveryKey) Public() *RecoveryKey { return &RecoveryKey{pub: k.pub} }

// HasPrivate reports whether the key can decrypt.
func (k *RecoveryKey) HasPrivate() bool { return k.priv != nil }

// Fingerprint identifies the key pair (first 16 hex digits of the SHA-256 of the public key).
func (k *RecoveryKey) Fingerprint() string {
	s := sha256.Sum256(k.pub.Bytes())
	return hex.EncodeToString(s[:8])
}

// MarshalPublic is the text form of the public key.
func (k *RecoveryKey) MarshalPublic() []byte {
	return []byte(pubPrefix + base64.RawURLEncoding.EncodeToString(k.pub.Bytes()) + "\n")
}

// MarshalPrivate is the text form of the private key.
func (k *RecoveryKey) MarshalPrivate() ([]byte, error) {
	if k.priv == nil {
		return nil, errors.New("ctlbackup: no private key")
	}
	return []byte(privPrefix + base64.RawURLEncoding.EncodeToString(k.priv.Bytes()) + "\n"), nil
}

// ParseRecoveryKey reads either text form.
func ParseRecoveryKey(b []byte) (*RecoveryKey, error) {
	s := strings.TrimSpace(string(b))
	switch {
	case strings.HasPrefix(s, privPrefix):
		raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(s, privPrefix))
		if err != nil {
			return nil, fmt.Errorf("ctlbackup: recovery key: %w", err)
		}
		p, err := ecdh.X25519().NewPrivateKey(raw)
		if err != nil {
			return nil, fmt.Errorf("ctlbackup: recovery key: %w", err)
		}
		return &RecoveryKey{priv: p, pub: p.PublicKey()}, nil
	case strings.HasPrefix(s, pubPrefix):
		raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(s, pubPrefix))
		if err != nil {
			return nil, fmt.Errorf("ctlbackup: recovery public key: %w", err)
		}
		p, err := ecdh.X25519().NewPublicKey(raw)
		if err != nil {
			return nil, fmt.Errorf("ctlbackup: recovery public key: %w", err)
		}
		return &RecoveryKey{pub: p}, nil
	}
	return nil, errors.New("ctlbackup: not a PGForge recovery key")
}

// LoadRecoveryKey reads a key file.
func LoadRecoveryKey(path string) (*RecoveryKey, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseRecoveryKey(b)
}

// header is the clear-text part of an archive; it is authenticated as AAD.
type header struct {
	Mode string `json:"mode"` // "x25519" or "scrypt"
	// x25519: the ephemeral public key and the recipient fingerprint.
	Ephemeral string `json:"ephemeral,omitempty"`
	Recipient string `json:"recipient,omitempty"`
	// scrypt: salt and cost.
	Salt string `json:"salt,omitempty"`
	N    int    `json:"n,omitempty"`
	R    int    `json:"r,omitempty"`
	P    int    `json:"p,omitempty"`
	// Nonce of the single AES-256-GCM message.
	Nonce string `json:"nonce"`
}

// Key decrypts or encrypts an archive: a recovery key or a passphrase.
type Key struct {
	Recovery   *RecoveryKey
	Passphrase []byte
}

func (k Key) valid() error {
	if (k.Recovery == nil) == (len(k.Passphrase) == 0) {
		return errors.New("ctlbackup: exactly one of a recovery key or a passphrase is required")
	}
	if len(k.Passphrase) > 0 && len(k.Passphrase) < 12 {
		return errors.New("ctlbackup: the passphrase must be at least 12 characters")
	}
	return nil
}

func gcm(key []byte) (cipher.AEAD, error) {
	b, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(b)
}

// Seal encrypts plain into the archive format.
func Seal(plain []byte, k Key) ([]byte, error) {
	if err := k.valid(); err != nil {
		return nil, err
	}
	var h header
	var key []byte
	if k.Recovery != nil {
		eph, err := ecdh.X25519().GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
		shared, err := eph.ECDH(k.Recovery.pub)
		if err != nil {
			return nil, err
		}
		salt := append(eph.PublicKey().Bytes(), k.Recovery.pub.Bytes()...)
		if key, err = hkdf.Key(sha256.New, shared, salt, hkdfInfo, 32); err != nil {
			return nil, err
		}
		h.Mode, h.Ephemeral, h.Recipient = "x25519", base64.RawURLEncoding.EncodeToString(eph.PublicKey().Bytes()), k.Recovery.Fingerprint()
	} else {
		salt := make([]byte, 16)
		if _, err := io.ReadFull(rand.Reader, salt); err != nil {
			return nil, err
		}
		var err error
		if key, err = scrypt.Key(k.Passphrase, salt, scryptN, scryptR, scryptP, 32); err != nil {
			return nil, err
		}
		h.Mode, h.Salt, h.N, h.R, h.P = "scrypt", base64.RawURLEncoding.EncodeToString(salt), scryptN, scryptR, scryptP
	}
	aead, err := gcm(key)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	h.Nonce = base64.RawURLEncoding.EncodeToString(nonce)
	hb, err := json.Marshal(h)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	out.WriteString(magic)
	out.Write(hb)
	out.WriteByte('\n')
	aad := append([]byte(nil), out.Bytes()...)
	out.Write(aead.Seal(nil, nonce, plain, aad))
	return out.Bytes(), nil
}

// ErrWrongKey means the archive could not be authenticated with the key.
var ErrWrongKey = errors.New("ctlbackup: wrong key or damaged archive")

func parseHeader(b []byte) (header, []byte, []byte, error) {
	var h header
	if !bytes.HasPrefix(b, []byte(magic)) {
		return h, nil, nil, errors.New("ctlbackup: not a PGForge controller backup")
	}
	end := bytes.IndexByte(b[len(magic):], '\n')
	if end < 0 {
		return h, nil, nil, errors.New("ctlbackup: truncated header")
	}
	end += len(magic)
	if err := json.Unmarshal(b[len(magic):end], &h); err != nil {
		return h, nil, nil, fmt.Errorf("ctlbackup: header: %w", err)
	}
	return h, b[:end+1], b[end+1:], nil
}

// Describe returns how an archive is encrypted ("x25519 <fingerprint>" or "passphrase").
func Describe(b []byte) (string, error) {
	h, _, _, err := parseHeader(b)
	if err != nil {
		return "", err
	}
	if h.Mode == "x25519" {
		return "recovery key " + h.Recipient, nil
	}
	return "passphrase", nil
}

// Open decrypts an archive.
func Open(b []byte, k Key) ([]byte, error) {
	h, aad, ct, err := parseHeader(b)
	if err != nil {
		return nil, err
	}
	nonce, err := base64.RawURLEncoding.DecodeString(h.Nonce)
	if err != nil {
		return nil, fmt.Errorf("ctlbackup: header nonce: %w", err)
	}
	var key []byte
	switch h.Mode {
	case "x25519":
		if k.Recovery == nil || !k.Recovery.HasPrivate() {
			return nil, fmt.Errorf("ctlbackup: the archive is encrypted to recovery key %s; give its private key", h.Recipient)
		}
		if k.Recovery.Fingerprint() != h.Recipient {
			return nil, fmt.Errorf("ctlbackup: the archive is encrypted to recovery key %s, not %s", h.Recipient, k.Recovery.Fingerprint())
		}
		raw, err := base64.RawURLEncoding.DecodeString(h.Ephemeral)
		if err != nil {
			return nil, fmt.Errorf("ctlbackup: header: %w", err)
		}
		eph, err := ecdh.X25519().NewPublicKey(raw)
		if err != nil {
			return nil, fmt.Errorf("ctlbackup: header: %w", err)
		}
		shared, err := k.Recovery.priv.ECDH(eph)
		if err != nil {
			return nil, err
		}
		salt := append(eph.Bytes(), k.Recovery.pub.Bytes()...)
		if key, err = hkdf.Key(sha256.New, shared, salt, hkdfInfo, 32); err != nil {
			return nil, err
		}
	case "scrypt":
		if len(k.Passphrase) == 0 {
			return nil, errors.New("ctlbackup: the archive is encrypted with a passphrase")
		}
		if h.N <= 1 || h.N > 1<<20 || h.R <= 0 || h.R > 32 || h.P <= 0 || h.P > 16 {
			return nil, errors.New("ctlbackup: header: scrypt cost out of range")
		}
		salt, err := base64.RawURLEncoding.DecodeString(h.Salt)
		if err != nil {
			return nil, fmt.Errorf("ctlbackup: header: %w", err)
		}
		if key, err = scrypt.Key(k.Passphrase, salt, h.N, h.R, h.P, 32); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("ctlbackup: unknown encryption %q", h.Mode)
	}
	aead, err := gcm(key)
	if err != nil {
		return nil, err
	}
	if len(nonce) != aead.NonceSize() {
		return nil, errors.New("ctlbackup: header: bad nonce")
	}
	pt, err := aead.Open(nil, nonce, ct, aad)
	if err != nil {
		return nil, ErrWrongKey
	}
	return pt, nil
}
