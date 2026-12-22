package agent

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestMigrationSourceValidate(t *testing.T) {
	ok := MigrationSource{Host: "10.0.0.5", Database: "app", User: "ro", Password: "x"}
	if err := ok.Validate(); err != nil || ok.Port != 5432 || ok.SSLMode != "prefer" {
		t.Fatalf("%v %+v", err, ok)
	}
	for _, m := range []MigrationSource{
		{Host: "/tmp", Database: "app", User: "ro"},
		{Host: "a b", Database: "app", User: "ro"},
		{Host: "h", User: "ro"},
		{Host: "h", Database: "app"},
		{Host: "h", Database: "app", User: "ro", Port: 70000},
		{Host: "h", Database: "app", User: "ro", SSLMode: "allow"},
		{Host: "h", Database: "app", User: "ro", Password: "a\nDROP TABLE x;"},
	} {
		if m.Validate() == nil {
			t.Errorf("accepted %+v", m)
		}
	}
	if s := (MigrationSource{Host: "h", Port: 1, Database: `a' host='evil\`, User: "u", SSLMode: "require"}).conninfo(); !strings.Contains(s, `dbname='a\' host=\'evil\\'`) {
		t.Errorf("conninfo: %s", s)
	}
}

// inputExec records what a command got on stdin and in its arguments.
type inputExec struct {
	args, input string
	err         error
}

func (x *inputExec) Exec(ctx context.Context, name string, args ...string) (string, error) {
	return x.ExecInput(ctx, nil, name, args...)
}

func (x *inputExec) ExecInput(_ context.Context, in []byte, name string, args ...string) (string, error) {
	x.args, x.input = name+" "+strings.Join(args, " "), string(in)
	return "", x.err
}

func TestSourceSQLKeepsThePasswordOutOfArguments(t *testing.T) {
	x := &inputExec{err: errors.New("docker exec ...: exit status 2: psql: error: FATAL: unsupported startup parameter: options")}
	o := &Ops{X: x}
	_, err := o.sourceSQL(context.Background(), MigrationSource{Host: "h", Port: 5432, Database: "d", User: "u", Password: "s3cret", SSLMode: "require"}, "SELECT 1")
	if strings.Contains(x.args, "s3cret") || !strings.HasPrefix(x.input, "s3cret\nSELECT 1") {
		t.Fatalf("args %q input %q", x.args, x.input)
	}
	if !strings.Contains(x.args, "default_transaction_read_only=on") {
		t.Fatalf("the source session is not read-only: %s", x.args)
	}
	if err == nil || strings.Contains(err.Error(), "docker") || !strings.Contains(err.Error(), "PgBouncer") {
		t.Fatalf("error: %v", err)
	}
}

func TestTrialSQL(t *testing.T) {
	one, two := 1, 2
	sh := &trialShape{Time: "ts", Interval: "7 days", Columns: []trialColumn{{"ts", "timestamp with time zone"}, {`de"v`, "integer"}},
		Compression: []trialCompression{{Name: `de"v`, Segment: &one}, {Name: "ts", Order: &one}, {Name: "n", Order: &two, Asc: true, NullFirst: true}},
		Ranges:      [][2]string{{"2026-01-01 00:00:00+00", "2026-01-08 00:00:00+00"}}}
	q := sh.createSQL(0)
	for _, want := range []string{`CREATE TABLE s0 ("ts" timestamp with time zone, "de""v" integer)`, `INTERVAL '7 days'`,
		`compress_segmentby = '"de""v"'`, `compress_orderby = '"ts" DESC NULLS LAST, "n" NULLS FIRST'`} {
		if !strings.Contains(q, want) {
			t.Errorf("missing %s in\n%s", want, q)
		}
	}
	if q := sh.sampleSQL("a", "b", 0); q != `SELECT * FROM "a"."b" WHERE "ts" >= '2026-01-01 00:00:00+00'::timestamptz AND "ts" < '2026-01-08 00:00:00+00'::timestamptz` {
		t.Error(q)
	}
}
