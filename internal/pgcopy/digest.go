package pgcopy

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"math/bits"
)

// Digest describes a set of rows. Rows and Sum do not depend on the order of
// the rows, so the digests of a table's pieces add up to the digest of the
// table, however another server splits or orders it.
type Digest struct {
	Rows int64 `json:"rows"`
	// Bytes is the size of the COPY text.
	Bytes int64 `json:"bytes"`
	// Sum is the sum, modulo 2^128, of a hash of every row.
	Sum Sum128 `json:"sum"`
}

// Sum128 is a 128-bit number, written as 32 hex digits.
type Sum128 struct{ Hi, Lo uint64 }

func (s Sum128) String() string {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], s.Hi)
	binary.BigEndian.PutUint64(b[8:], s.Lo)
	return hex.EncodeToString(b[:])
}

// MarshalJSON writes the hex form.
func (s Sum128) MarshalJSON() ([]byte, error) { return json.Marshal(s.String()) }

// UnmarshalJSON reads the hex form.
func (s *Sum128) UnmarshalJSON(b []byte) error {
	var t string
	if err := json.Unmarshal(b, &t); err != nil {
		return err
	}
	raw, err := hex.DecodeString(t)
	if err != nil || len(raw) != 16 {
		return fmt.Errorf("invalid row sum %q", t)
	}
	s.Hi, s.Lo = binary.BigEndian.Uint64(raw[:8]), binary.BigEndian.Uint64(raw[8:])
	return nil
}

func (s *Sum128) add(o Sum128) {
	var c uint64
	s.Lo, c = bits.Add64(s.Lo, o.Lo, 0)
	s.Hi, _ = bits.Add64(s.Hi, o.Hi, c)
}

// Add merges the digest of other rows into d.
func (d *Digest) Add(o Digest) {
	d.Rows += o.Rows
	d.Bytes += o.Bytes
	d.Sum.add(o.Sum)
}

// Same reports whether two digests describe the same rows.
func (d Digest) Same(o Digest) bool { return d == o }

// DigestWriter computes the digest of COPY text written to it (each row is one
// line: COPY escapes line breaks inside values) and the SHA-256 of the stream.
type DigestWriter struct {
	d      Digest
	stream hash.Hash
	row    hash.Hash
	sum    [sha256.Size]byte
}

// NewDigestWriter returns an empty digest.
func NewDigestWriter() *DigestWriter {
	return &DigestWriter{stream: sha256.New(), row: sha256.New()}
}

func (w *DigestWriter) Write(p []byte) (int, error) {
	w.stream.Write(p)
	w.d.Bytes += int64(len(p))
	for b := p; len(b) > 0; {
		i := bytes.IndexByte(b, '\n')
		if i < 0 {
			w.row.Write(b)
			break
		}
		w.row.Write(b[:i])
		h := w.row.Sum(w.sum[:0])
		w.d.Sum.add(Sum128{binary.BigEndian.Uint64(h[:8]), binary.BigEndian.Uint64(h[8:16])})
		w.d.Rows++
		w.row.Reset()
		b = b[i+1:]
	}
	return len(p), nil
}

// Digest is the digest of the complete rows written so far.
func (w *DigestWriter) Digest() Digest { return w.d }

// SHA256 is the hash of the stream written so far.
func (w *DigestWriter) SHA256() string { return hex.EncodeToString(w.stream.Sum(nil)) }
