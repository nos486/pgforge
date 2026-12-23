package agent

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestSuperuserSessions(t *testing.T) {
	ctx := context.Background()
	x := &sqlExec{}
	o := &Ops{X: x}
	for db, want := range map[string]string{
		"app":              " -d app ",
		"a b":              " -d a b ",
		"a=b":              " -d dbname='a=b' ",
		"postgres://evil/": " -d dbname='postgres://evil/' ",
		`it's=\`:           ` -d dbname='it\'s=\\' `,
	} {
		x.lines = nil
		_, _ = o.psql(ctx, db, "SELECT 1")
		_, _ = o.psqlInput(ctx, db, "SELECT 1;")
		for _, l := range x.lines {
			if !strings.Contains(l, " -e PGOPTIONS=-c search_path=pg_catalog -u postgres postgres psql -X ") || !strings.Contains(l+" ", want) {
				t.Errorf("%s: %s", db, l)
			}
		}
	}
}

// The look-alike check knows every function the agent calls.
func TestTimescaleCalls(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) < 20 {
		t.Fatal(files, err)
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range regexp.MustCompile(`\{ts\}\.([a-z_]+)`).FindAllStringSubmatch(string(b), -1) {
			if !slices.Contains(tsCalled, m[1]) {
				t.Errorf("%s calls %s, which tsCalled does not have", f, m[1])
			}
		}
	}
}

func TestTimescaleSchema(t *testing.T) {
	ctx := context.Background()
	for out, want := range map[string]string{
		`{"schema":"public","foreign":null}`: "public",
		`{"schema":"ts_ext","foreign":null}`: "ts_ext",
		`{}`:                                 "",
		`{"schema":"public","foreign":"show_chunks"}`: "error",
		`{"schema":"we\"ird","foreign":null}`:         "error",
	} {
		o := &Ops{X: &sqlExec{rules: []sqlRule{{match: timescaleSQL, out: out}, {match: "SELECT ", out: "done"}}}}
		s, err := o.timescaleIn(ctx, "app")
		if want == "error" {
			if err == nil {
				t.Errorf("%s: accepted as %q", out, s)
			}
			continue
		}
		if err != nil || s != want {
			t.Errorf("%s: %q, %v", out, s, err)
		}
		q, err := o.timescale(ctx, "app", "SELECT {ts}.show_chunks('x')")
		if want == "" {
			if err != errNoTimescale {
				t.Errorf("without the extension: %q %v", q, err)
			}
			continue
		}
		in := o.X.(*sqlExec).stdin
		if err != nil || !strings.HasPrefix(in[len(in)-1], "SELECT "+want+".show_chunks('x')") {
			t.Errorf("%v: %q", err, in)
		}
	}
}

// tsSource is a database with TimescaleDB in a schema of its own.
type tsSource struct{ lines, queries []string }

func (x *tsSource) Exec(ctx context.Context, name string, args ...string) (string, error) {
	return x.ExecInput(ctx, nil, name, args...)
}

func (x *tsSource) ExecInput(_ context.Context, in []byte, name string, args ...string) (string, error) {
	q := string(in)
	x.lines, x.queries = append(x.lines, name+" "+strings.Join(args, " ")), append(x.queries, q)
	switch {
	case strings.Contains(q, "'version_num'"):
		return `{"version":"18.1","timescaledb":"2.20.0"}`, nil
	case strings.Contains(q, "FROM pg_extension e"):
		return `{"schema":"ts_ext","foreign":null}`, nil
	}
	return "[]", nil
}

// A move reads the user's database as the superuser.
func TestInspectNamesTimescale(t *testing.T) {
	x := &tsSource{}
	f, err := (&Ops{X: x}).inspect(context.Background(), MigrationSource{Host: "h", Port: 5432, Database: "app", User: "postgres", SSLMode: "disable"})
	if err != nil || f.HypertablesErr != "" {
		t.Fatal(f, err)
	}
	all := strings.Join(x.queries, "\n")
	for _, fn := range []string{"chunks_detailed_size(", "hypertable_detailed_size(", "hypertable_compression_stats("} {
		if !strings.Contains(all, "ts_ext."+fn) || strings.Contains(all, " "+fn) || strings.Contains(all, "{ts}") {
			t.Errorf("%s is not named with its schema", fn)
		}
	}
	for _, l := range x.lines {
		if !strings.Contains(l, "-c search_path=pg_catalog") {
			t.Errorf("no search_path: %s", l)
		}
	}
}
