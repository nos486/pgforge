// Package pgcopy copies PostgreSQL tables in pieces: it lists the tables of a
// database, splits each one into pieces that parallel workers can copy, and
// streams a piece out of one server or into another with a digest of its rows.
//
// Hypertables are the reason it exists. The rows of a TimescaleDB hypertable
// live in chunks, so pg_dump of the table alone returns no rows, and a dump of
// the chunks can only be restored into the same TimescaleDB version. Here a
// hypertable piece is a time range read through the hypertable itself, which
// works for compressed chunks and across versions. Large plain tables and
// partitions are split by ctid ranges.
//
// The package has no backup-specific parts. Everything runs through psql (the
// repository has no PostgreSQL driver), so the caller decides where psql runs.
package pgcopy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
)

// DB is one database reached through client programs.
type DB struct {
	// Tool returns a command that runs a PostgreSQL client program ("psql",
	// "pg_dump") connected to database (through PGDATABASE, so that a name is
	// never read as a connection string). Stdin must reach the program.
	Tool func(ctx context.Context, database, program string, args ...string) *exec.Cmd
	Name string
}

// Rel names a relation.
type Rel struct {
	Schema string `json:"schema"`
	Name   string `json:"name"`
}

// SQL is the quoted, schema-qualified name.
func (r Rel) SQL() string { return Ident(r.Schema) + "." + Ident(r.Name) }

func (r Rel) String() string { return r.Schema + "." + r.Name }

// Ident quotes an identifier.
func Ident(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// Literal quotes a string literal. Backslashes are safe because every session
// sets standard_conforming_strings.
func Literal(s string) string { return `'` + strings.ReplaceAll(s, `'`, `''`) + `'` }

// preamble pins everything that changes how a value is written as text, so the
// same row has the same digest on every server, and the order of a sequential
// scan, so an unchanged piece gives the same bytes every time. No timeout may
// end a copy that runs for hours.
const preamble = `SET standard_conforming_strings = on;
SET client_encoding = 'UTF8';
SET client_min_messages = warning;
SET search_path = '';
SET TimeZone = 'UTC';
SET DateStyle = 'ISO, YMD';
SET IntervalStyle = 'postgres';
SET extra_float_digits = 1;
SET bytea_output = 'hex';
SET lc_monetary = 'C';
SET row_security = off;
SET synchronize_seqscans = off;
SET max_parallel_workers_per_gather = 0;
DO $pgf$ BEGIN PERFORM pg_catalog.set_config(name, '0', false) FROM pg_catalog.pg_settings
 WHERE name IN ('statement_timeout', 'lock_timeout', 'transaction_timeout', 'idle_in_transaction_session_timeout', 'idle_session_timeout'); END $pgf$;
`

// scanOrder makes a read use a sequential scan where one is possible.
const scanOrder = `SET enable_indexscan = off;
SET enable_indexonlyscan = off;
SET enable_bitmapscan = off;
`

func (d DB) psql(ctx context.Context) *exec.Cmd {
	return d.Tool(ctx, d.Name, "psql", "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-f", "-")
}

// run starts cmd with the given streams and adds stderr to its error.
func run(cmd *exec.Cmd, in io.Reader, out io.Writer) error {
	var errb tailBuffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = in, out, &errb
	if err := cmd.Run(); err != nil {
		if msg := strings.TrimSpace(errb.String()); msg != "" {
			return fmt.Errorf("%w: %s", err, msg)
		}
		return err
	}
	return nil
}

// tailBuffer keeps the last few kilobytes written to it.
type tailBuffer struct{ b []byte }

func (t *tailBuffer) Write(p []byte) (int, error) {
	const keep = 8 << 10
	t.b = append(t.b, p...)
	if len(t.b) > 2*keep {
		t.b = append([]byte("..."), t.b[len(t.b)-keep:]...)
	}
	return len(p), nil
}

func (t *tailBuffer) String() string { return string(t.b) }

// Query runs SQL statements and returns their output (unaligned, tuples only).
func (d DB) Query(ctx context.Context, sql string) (string, error) {
	var out bytes.Buffer
	err := run(d.psql(ctx), strings.NewReader(preamble+sql+"\n"), &out)
	return strings.TrimSpace(out.String()), err
}

// QueryJSON runs a query that returns one JSON value and decodes it.
func (d DB) QueryJSON(ctx context.Context, sql string, v any) error {
	out, err := d.Query(ctx, sql)
	if err != nil {
		return err
	}
	if out == "" {
		return errors.New("the query returned nothing")
	}
	return json.Unmarshal([]byte(out), v)
}

// Snapshot is an exported snapshot: every reader that uses it sees the
// database at the same moment. It holds a transaction open until Close, which
// keeps vacuum on that server from removing newer dead rows.
type Snapshot struct {
	ID    string
	stdin io.WriteCloser
	done  chan error
}

// ExportSnapshot opens a snapshot and takes ACCESS SHARE locks on the tables,
// as pg_dump does. The locks matter: TRUNCATE (which TimescaleDB uses when it
// compresses a chunk) is not snapshot-safe, and without a lock a reader would
// silently find the chunk empty.
func (d DB) ExportSnapshot(ctx context.Context, lock []Rel) (*Snapshot, error) {
	cmd := d.psql(ctx)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	var errb tailBuffer
	cmd.Stderr = &errb
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	var sql strings.Builder
	sql.WriteString(preamble + "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\nSET LOCAL lock_timeout = '60s';\n")
	for _, r := range lock {
		sql.WriteString("LOCK TABLE " + r.SQL() + " IN ACCESS SHARE MODE;\n")
	}
	// The first query fixes the snapshot, after the locks are held.
	sql.WriteString("SELECT pg_catalog.pg_export_snapshot();\n")
	s := &Snapshot{stdin: stdin, done: make(chan error, 1)}
	go func() { _, _ = io.WriteString(stdin, sql.String()) }()
	var line []byte
	buf := make([]byte, 1)
	for {
		n, err := stdout.Read(buf)
		if n == 1 && buf[0] == '\n' {
			break
		}
		line = append(line, buf[:n]...)
		if err != nil {
			werr := cmd.Wait()
			return nil, fmt.Errorf("could not open a snapshot: %v: %s", werr, strings.TrimSpace(errb.String()))
		}
	}
	s.ID = strings.TrimSpace(string(line))
	go func() {
		_, _ = io.Copy(io.Discard, stdout)
		s.done <- cmd.Wait()
	}()
	return s, nil
}

// Close ends the snapshot's transaction.
func (s *Snapshot) Close() {
	if s == nil {
		return
	}
	_, _ = io.WriteString(s.stdin, "ROLLBACK;\n")
	_ = s.stdin.Close()
	<-s.done
}

func (s *Snapshot) begin() string {
	b := "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\n"
	if s != nil {
		b += "SET TRANSACTION SNAPSHOT " + Literal(s.ID) + ";\n"
	}
	return b
}

// CopyOut streams the rows of a piece in COPY text format, one line per row.
// snap may be nil: the piece is then read in its own short transaction.
func (d DB) CopyOut(ctx context.Context, snap *Snapshot, t *Table, p Piece, w io.Writer) error {
	sql := preamble + scanOrder + snap.begin() + "COPY (" + p.Select(t) + ") TO STDOUT;\nCOMMIT;\n"
	if err := run(d.psql(ctx), strings.NewReader(sql), w); err != nil {
		return fmt.Errorf("copy out %s: %w", p, err)
	}
	return nil
}

// Load says where and how CopyIn writes.
type Load struct {
	Into Rel
	// Columns of the stream, in its order (Table.CopyColumns).
	Columns []string
	// Before and After run in the transaction that loads the rows: a DELETE of
	// the piece's range (Piece.Where), or a "piece done" record.
	Before, After []string
}

// CopyIn loads a stream written by CopyOut in one transaction. When r fails
// before its end nothing is committed.
func (d DB) CopyIn(ctx context.Context, l Load, r io.Reader) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var head, tail strings.Builder
	head.WriteString(preamble + "BEGIN;\n")
	for _, s := range l.Before {
		head.WriteString(s + ";\n")
	}
	head.WriteString("COPY " + l.Into.SQL() + " (" + identList(l.Columns) + ") FROM STDIN;\n")
	tail.WriteString("\\.\n")
	for _, s := range l.After {
		tail.WriteString(s + ";\n")
	}
	tail.WriteString("COMMIT;\n")
	src := &failReader{r: r, cancel: cancel}
	err := run(d.psql(ctx), io.MultiReader(strings.NewReader(head.String()), src, strings.NewReader(tail.String())), io.Discard)
	if src.err != nil {
		return fmt.Errorf("load %s: reading the piece: %w", l.Into, src.err)
	}
	if err != nil {
		return fmt.Errorf("load %s: %w", l.Into, err)
	}
	return nil
}

// failReader remembers a read error and stops psql, so that a truncated
// stream is never followed by the end-of-data mark and COMMIT.
type failReader struct {
	r      io.Reader
	cancel context.CancelFunc
	err    error
}

func (f *failReader) Read(p []byte) (int, error) {
	n, err := f.r.Read(p)
	if err != nil && err != io.EOF {
		f.err = err
		f.cancel()
	}
	return n, err
}

func identList(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = Ident(n)
	}
	return strings.Join(q, ", ")
}

// CopyRelation streams one relation as it is (no children), all its columns
// except generated ones: what pg_dump writes for it.
func (d DB) CopyRelation(ctx context.Context, r Rel, w io.Writer) error {
	if err := run(d.psql(ctx), strings.NewReader(preamble+"COPY "+r.SQL()+" TO STDOUT;\n"), w); err != nil {
		return fmt.Errorf("read %s: %w", r, err)
	}
	return nil
}
