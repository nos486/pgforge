package store

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/crypto/argon2"
)

// Master key unseal by passphrase (plan §11.26, §14). Sealing moves
// master.key and signing.key into keys.sealed, encrypted with a key derived
// from a passphrase (Argon2id), and removes the plain files. The controller
// then starts sealed and needs the passphrase before it can read a secret.

// SealedFile is the name of the sealed key file in the data directory.
const SealedFile = "keys.sealed"

// ErrSealed means the keys are sealed and a passphrase is needed.
var ErrSealed = errors.New("store: the master key is sealed; a passphrase is needed")

// ErrBadPassphrase means the passphrase does not open keys.sealed.
var ErrBadPassphrase = errors.New("store: wrong passphrase")

// MinPassphrase is the shortest passphrase Seal accepts.
const MinPassphrase = 12

type sealedFile struct {
	Version    int    `json:"version"`
	KDF        string `json:"kdf"`
	Time       uint32 `json:"time"`
	MemoryKiB  uint32 `json:"memory_kib"`
	Threads    uint8  `json:"threads"`
	Salt       []byte `json:"salt"`
	Nonce      []byte `json:"nonce"`
	Ciphertext []byte `json:"ciphertext"`
}

type sealedKeys struct {
	Master  string `json:"master"`
	Signing string `json:"signing"`
}

// KDF cost: RFC 9106's second recommended option (64 MiB, 3 passes).
var kdfTime, kdfMemory uint32 = 3, 64 * 1024

const kdfThreads = 4

// Sealed reports whether dir holds sealed keys.
func Sealed(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, SealedFile))
	return err == nil
}

// OpenWithPassphrase unseals the keys of dir and opens the store.
func OpenWithPassphrase(dir, passphrase string) (*Store, error) {
	k, err := unseal(dir, passphrase)
	if err != nil {
		return nil, err
	}
	master, err1 := hex.DecodeString(k.Master)
	sig, err2 := hex.DecodeString(k.Signing)
	if err1 != nil || err2 != nil || len(master) != 32 || len(sig) != 32 {
		return nil, errors.New("store: keys.sealed holds invalid keys")
	}
	return openWithKeys(dir, master, sig)
}

// Seal encrypts master.key and signing.key of dir with the passphrase into
// keys.sealed and removes the plain key files. The store must not be open.
func Seal(dir, passphrase string) error {
	if len(passphrase) < MinPassphrase {
		return fmt.Errorf("store: the passphrase needs at least %d characters", MinPassphrase)
	}
	if Sealed(dir) {
		return errors.New("store: the keys are already sealed; use change-passphrase")
	}
	var k sealedKeys
	for _, x := range []struct {
		file string
		dst  *string
	}{{"master.key", &k.Master}, {"signing.key", &k.Signing}} {
		b, err := os.ReadFile(filepath.Join(dir, x.file))
		if err != nil {
			return fmt.Errorf("store: %w (start the controller once before sealing)", err)
		}
		if raw, err := hex.DecodeString(string(b)); err != nil || len(raw) != 32 {
			return errors.New("store: invalid key in " + x.file)
		}
		*x.dst = string(b)
	}
	if err := writeSealed(dir, k, passphrase); err != nil {
		return err
	}
	// Read it back before the plain keys go away.
	if got, err := unseal(dir, passphrase); err != nil || got != k {
		os.Remove(filepath.Join(dir, SealedFile))
		return fmt.Errorf("store: the sealed file does not read back: %v", err)
	}
	for _, f := range []string{"master.key", "signing.key"} {
		if err := wipe(filepath.Join(dir, f)); err != nil {
			return err
		}
	}
	return nil
}

// ChangePassphrase seals the keys again under a new passphrase.
func ChangePassphrase(dir, old, next string) error {
	if len(next) < MinPassphrase {
		return fmt.Errorf("store: the passphrase needs at least %d characters", MinPassphrase)
	}
	k, err := unseal(dir, old)
	if err != nil {
		return err
	}
	return writeSealed(dir, k, next)
}

func deriveKey(passphrase string, salt []byte, t, m uint32, p uint8) []byte {
	return argon2.IDKey([]byte(passphrase), salt, t, m, p, 32)
}

func writeSealed(dir string, k sealedKeys, passphrase string) error {
	plain, err := json.Marshal(k)
	if err != nil {
		return err
	}
	f := sealedFile{Version: 1, KDF: "argon2id", Time: kdfTime, MemoryKiB: kdfMemory, Threads: kdfThreads, Salt: make([]byte, 16)}
	if _, err := io.ReadFull(rand.Reader, f.Salt); err != nil {
		return err
	}
	gcm, err := newGCM(deriveKey(passphrase, f.Salt, f.Time, f.MemoryKiB, f.Threads))
	if err != nil {
		return err
	}
	f.Nonce = make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, f.Nonce); err != nil {
		return err
	}
	f.Ciphertext = gcm.Seal(nil, f.Nonce, plain, []byte("pgforge-keys-v1"))
	b, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return err
	}
	p := filepath.Join(dir, SealedFile)
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

func unseal(dir, passphrase string) (sealedKeys, error) {
	var k sealedKeys
	b, err := os.ReadFile(filepath.Join(dir, SealedFile))
	if err != nil {
		return k, err
	}
	var f sealedFile
	if err := json.Unmarshal(b, &f); err != nil {
		return k, fmt.Errorf("store: %s: %w", SealedFile, err)
	}
	if f.Version != 1 || f.KDF != "argon2id" || f.MemoryKiB == 0 || f.Time == 0 || f.Threads == 0 {
		return k, fmt.Errorf("store: unsupported %s (version %d, kdf %s)", SealedFile, f.Version, f.KDF)
	}
	gcm, err := newGCM(deriveKey(passphrase, f.Salt, f.Time, f.MemoryKiB, f.Threads))
	if err != nil {
		return k, err
	}
	if len(f.Nonce) != gcm.NonceSize() {
		return k, fmt.Errorf("store: %s: invalid nonce", SealedFile)
	}
	plain, err := gcm.Open(nil, f.Nonce, f.Ciphertext, []byte("pgforge-keys-v1"))
	if err != nil {
		return k, ErrBadPassphrase
	}
	if err := json.Unmarshal(plain, &k); err != nil {
		return k, fmt.Errorf("store: %s: %w", SealedFile, err)
	}
	return k, nil
}

func newGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// wipe overwrites a small file with zeros, syncs it and removes it. On
// copy-on-write or journaling file systems the old blocks may survive, so a
// copy of the data directory taken before sealing still holds the plain key.
func wipe(p string) error {
	st, err := os.Stat(p)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(p, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, werr := f.Write(make([]byte, st.Size()))
	serr := f.Sync()
	cerr := f.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		return err
	}
	return os.Remove(p)
}
