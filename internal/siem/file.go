package siem

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// File is the JSON-lines sink: one record per line, appended and fsynced per
// batch. The file is opened for every batch, so logrotate can move it away
// (no copytruncate needed); a new file is created on the next batch.
type File struct {
	Path string
	Mode os.FileMode // default 0640
}

// Name implements Sink.
func (f *File) Name() string { return "file" }

// Target implements Sink.
func (f *File) Target() string { return f.Path }

// Close implements Sink.
func (f *File) Close() error { return nil }

// Write implements Sink.
func (f *File) Write(_ context.Context, recs []Record) (int, error) {
	var buf bytes.Buffer
	for _, r := range recs {
		b, err := r.marshal()
		if err != nil {
			return 0, err
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	mode := f.Mode
	if mode == 0 {
		mode = 0o640
	}
	if err := os.MkdirAll(filepath.Dir(f.Path), 0o750); err != nil {
		return 0, err
	}
	fh, err := os.OpenFile(f.Path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, mode)
	if err != nil {
		return 0, err
	}
	// A crash during a write can leave a partial last line: end it first so
	// the next record starts on a line of its own (readers skip the bad line).
	data := buf.Bytes()
	if st, err := fh.Stat(); err == nil && st.Size() > 0 {
		if rf, err := os.Open(f.Path); err == nil {
			last := make([]byte, 1)
			if _, err := rf.ReadAt(last, st.Size()-1); err == nil && last[0] != '\n' {
				data = append([]byte{'\n'}, data...)
			}
			rf.Close()
		}
	}
	if _, err := fh.Write(data); err != nil {
		fh.Close()
		return 0, fmt.Errorf("write %s: %w", f.Path, err)
	}
	if err := fh.Sync(); err != nil {
		fh.Close()
		return 0, fmt.Errorf("fsync %s: %w", f.Path, err)
	}
	return len(recs), fh.Close()
}

// LastShipped implements Resumer: the id and hash of the last complete line.
func (f *File) LastShipped() (int64, string, bool, error) {
	fh, err := os.Open(f.Path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, "", false, nil
	}
	if err != nil {
		return 0, "", false, err
	}
	defer fh.Close()
	st, err := fh.Stat()
	if err != nil {
		return 0, "", false, err
	}
	const tail = 1 << 20
	off := max(st.Size()-tail, 0)
	b := make([]byte, st.Size()-off)
	if _, err := fh.ReadAt(b, off); err != nil && !errors.Is(err, io.EOF) {
		return 0, "", false, err
	}
	// Ignore a partial last line (crash during a write); it is followed by a
	// complete copy of the same entry on the next batch.
	if i := bytes.LastIndexByte(b, '\n'); i >= 0 {
		b = b[:i]
	} else {
		return 0, "", false, nil
	}
	if i := bytes.LastIndexByte(b, '\n'); i >= 0 {
		b = b[i+1:]
	} else if off > 0 {
		return 0, "", false, nil
	}
	var r Record
	if err := json.Unmarshal(b, &r); err != nil || r.ID == 0 {
		return 0, "", false, nil
	}
	return r.ID, r.Hash, true, nil
}
