package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSettingSQL(t *testing.T) {
	for kv, want := range map[string]string{
		`search_path="$user", public, "a ""b"`: `ALTER DATABASE x SET search_path = '$user', 'public', 'a "b';`,
		`search_path=""`:                       `ALTER DATABASE x SET search_path = '';`,
		`work_mem=7MB`:                         `ALTER DATABASE x SET work_mem = '7MB';`,
		`app.name=it's, "one"`:                 `ALTER DATABASE x SET app.name = 'it''s, "one"';`,
	} {
		got, err := settingSQL("ALTER DATABASE x", kv)
		if err != nil || strings.TrimSpace(got) != want {
			t.Errorf("%s: %q %v", kv, got, err)
		}
	}
	for _, bad := range []string{"work_mem", "a b=1", "x; DROP=1", `search_path="open`} {
		if _, err := settingSQL("ALTER DATABASE x", bad); err == nil {
			t.Errorf("%s passed", bad)
		}
	}
}

func TestMoveRoleSQL(t *testing.T) {
	yes, no := true, false
	r := MoveRole{Name: `we"b`, Login: true, Superuser: true, ConnLimit: -1, Verifier: "SCRAM-SHA-256$1:a$b:c", Settings: []string{"work_mem=1MB"}}
	q, err := moveRoleSQL(r)
	if err != nil || !strings.HasPrefix(q, `CREATE ROLE "we""b" WITH LOGIN NOINHERIT`) || strings.Contains(q, "SUPERUSER") || !strings.Contains(q, "PASSWORD 'SCRAM-SHA-256$1:a$b:c'") {
		t.Errorf("%s %v", q, err)
	}
	if g := grantSQL(r, MoveGrant{Role: "g", Inherit: &no, Set: &yes}); g != "GRANT \"g\" TO \"we\"\"b\" WITH ADMIN false, INHERIT false, SET true;\n" {
		t.Error(g)
	}
	if g := grantSQL(r, MoveGrant{Role: "g", Admin: true}); g != "GRANT \"g\" TO \"we\"\"b\" WITH ADMIN OPTION;\n" {
		t.Error(g)
	}
}

func TestMoveRefusesOwnObjects(t *testing.T) {
	o := &Ops{}
	ctx := context.Background()
	if err := o.MoveSource(ctx, MoveSourceRequest{Database: "postgres", Action: "seal"}); err == nil {
		t.Error("postgres was closed")
	}
	if err := o.MoveSource(ctx, MoveSourceRequest{Database: "app", Action: "open", Password: "plain"}); err == nil {
		t.Error("a password in clear text")
	}
	if err := o.EntryPause(ctx, EntryPauseRequest{Database: "a; SHUTDOWN", Action: "pause"}); err == nil {
		t.Error("a command as a database name")
	}
}

// Several servers of a cluster are one source, whichever is the primary.
func TestSourceWithSeveralServers(t *testing.T) {
	m := MigrationSource{Host: "10.0.0.1,10.0.0.2", Database: "app", User: "u"}
	if err := m.Validate(); err != nil || !strings.Contains(m.conninfo(), "host='10.0.0.1,10.0.0.2'") || !strings.HasSuffix(m.conninfo(), "target_session_attrs=primary") {
		t.Errorf("%v %s", err, m.conninfo())
	}
	m.Host = "10.0.0.1,"
	if m.Validate() == nil {
		t.Error("an empty server passed")
	}
}

// Calls without a result must not fail on the answer.
func TestClientWithoutResult(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]bool{"started": true})
	}))
	defer ts.Close()
	c := &Client{BaseURL: ts.URL, HTTP: ts.Client()}
	if err := c.MigrationCopyStart(context.Background(), MigrationCopyRequest{}); err != nil {
		t.Error(err)
	}
}
