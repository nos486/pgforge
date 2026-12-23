package controller

import (
	"bytes"
	"encoding/base32"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/totp"
)

// call sends a request with a bearer value.
func call(t *testing.T, tok, method, url string, body any, hdr map[string]string) (int, map[string]any) {
	t.Helper()
	var rd io.Reader
	switch b := body.(type) {
	case nil:
	case []byte:
		rd = bytes.NewReader(b)
	default:
		j, _ := json.Marshal(b)
		rd = bytes.NewReader(j)
	}
	r, _ := http.NewRequest(method, url, rd)
	if tok != "" {
		r.Header.Set("Authorization", "Bearer "+tok)
	}
	for k, v := range hdr {
		r.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	b, _ := io.ReadAll(resp.Body)
	_ = json.Unmarshal(b, &out)
	return resp.StatusCode, out
}

func mkUser(t *testing.T, url, name, role string) {
	t.Helper()
	if code, out := call(t, "t0ken", "PUT", url+"/api/v1/users/"+name, map[string]any{"role": role, "password": "correct horse " + name}, nil); code != 200 {
		t.Fatalf("create %s: %d %v", name, code, out)
	}
}

func login(t *testing.T, url, name, code string) string {
	t.Helper()
	c, out := call(t, "", "POST", url+"/api/v1/login", map[string]string{"user": name, "password": "correct horse " + name, "code": code}, nil)
	if c != 200 {
		t.Fatalf("login %s: %d %v", name, c, out)
	}
	return out["token"].(string)
}

// Every route is classified: write routes must be listed in routePerms
// (unlisted writes fall back to admin), and listed routes must exist.
func TestRoutePermsCoverRoutes(t *testing.T) {
	files, _ := filepath.Glob("*.go")
	re := regexp.MustCompile(`HandleFunc\("([A-Z]+ /api/[^"]+)"`)
	seen := map[string]bool{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, _ := os.ReadFile(f)
		for _, m := range re.FindAllStringSubmatch(string(b), -1) {
			seen[m[1]] = true
			if !strings.HasPrefix(m[1], "GET ") {
				if _, ok := routePerms[m[1]]; !ok {
					t.Errorf("write route %q has no permission in routePerms", m[1])
				}
			}
		}
	}
	for p := range routePerms {
		if !seen[p] {
			t.Errorf("routePerms lists %q, which is not a route", p)
		}
	}
	for p := range fourEyesRules {
		if !seen[p] {
			t.Errorf("fourEyesRules lists %q, which is not a route", p)
		}
	}
}

func TestRolesSessionsTokens(t *testing.T) {
	ts := newServer(t)
	spec, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", spec, map[string]string{"If-Match": "0", "X-PGForge-Reason": "init"}); resp.StatusCode != 200 {
		t.Fatal(out)
	}
	mkUser(t, ts.URL, "alice", "viewer")
	mkUser(t, ts.URL, "bob", "dba")
	if code, _ := call(t, "t0ken", "PUT", ts.URL+"/api/v1/users/admin", map[string]any{"role": "admin", "password": "xxxxxxxxxxxxxxxx"}, nil); code != 400 {
		t.Fatalf("the name admin is reserved: %d", code)
	}
	if code, _ := call(t, "t0ken", "PUT", ts.URL+"/api/v1/users/eve", map[string]any{"role": "admin", "password": "short"}, nil); code != 400 {
		t.Fatalf("short password accepted: %d", code)
	}

	alice := login(t, ts.URL, "alice", "")
	if !strings.HasPrefix(alice, "pgfs_") {
		t.Fatalf("session token %q", alice)
	}
	if code, out := call(t, alice, "GET", ts.URL+"/api/v1/me", nil, nil); code != 200 || out["role"] != "viewer" || out["user"] != "alice" {
		t.Fatalf("me: %d %v", code, out)
	}
	if code, _ := call(t, alice, "GET", ts.URL+"/api/v1/clusters", nil, nil); code != 200 {
		t.Fatalf("viewer read: %d", code)
	}
	why := map[string]string{"If-Match": "1", "X-PGForge-Reason": "test"}
	if code, out := call(t, alice, "PUT", ts.URL+"/api/v1/clusters/main", spec, why); code != 403 {
		t.Fatalf("viewer wrote a cluster: %d %v", code, out)
	}
	for _, u := range []string{"/api/v1/audit", "/api/v1/users", "/api/v1/settings/ldap"} {
		if code, _ := call(t, alice, "GET", ts.URL+u, nil, nil); code != 403 {
			t.Fatalf("viewer read %s: %d", u, code)
		}
	}

	bob := login(t, ts.URL, "bob", "")
	if code, out := call(t, bob, "PUT", ts.URL+"/api/v1/clusters/main", spec, why); code != 200 {
		t.Fatalf("dba wrote a cluster: %d %v", code, out)
	}
	if code, _ := call(t, bob, "GET", ts.URL+"/api/v1/users", nil, nil); code != 403 {
		t.Fatalf("dba listed users: %d", code)
	}
	// The audit log names bob, and X-PGForge-Actor does not change that.
	if code, _ := call(t, bob, "PUT", ts.URL+"/api/v1/clusters/main", spec, map[string]string{"If-Match": "2", "X-PGForge-Reason": "x", "X-PGForge-Actor": "mallory"}); code != 200 {
		t.Fatal(code)
	}
	_, audit := call(t, "t0ken", "GET", ts.URL+"/api/v1/audit?limit=5", nil, nil)
	b, _ := json.Marshal(audit)
	if strings.Contains(string(b), "mallory") || !strings.Contains(string(b), `"actor":"bob"`) {
		t.Fatalf("actor spoofed: %s", b)
	}

	// API tokens act as their user; logout ends a session.
	code, out := call(t, alice, "POST", ts.URL+"/api/v1/me/tokens", map[string]any{"name": "grafana", "days": 30}, nil)
	if code != 200 || !strings.HasPrefix(out["token"].(string), "pgft_") {
		t.Fatalf("token: %d %v", code, out)
	}
	tok := out["token"].(string)
	if code, out := call(t, tok, "GET", ts.URL+"/api/v1/me", nil, nil); code != 200 || out["kind"] != "token" {
		t.Fatalf("token me: %d %v", code, out)
	}
	if code, _ := call(t, alice, "POST", ts.URL+"/api/v1/logout", nil, nil); code != 204 {
		t.Fatal(code)
	}
	if code, _ := call(t, alice, "GET", ts.URL+"/api/v1/me", nil, nil); code != 401 {
		t.Fatalf("session alive after logout: %d", code)
	}
	if code, _ := call(t, tok, "GET", ts.URL+"/api/v1/me", nil, nil); code != 200 {
		t.Fatalf("logout ended the token: %d", code)
	}

	// Disabling a user ends its sessions and tokens.
	if code, _ := call(t, "t0ken", "PUT", ts.URL+"/api/v1/users/alice", map[string]any{"role": "viewer", "disabled": true}, nil); code != 200 {
		t.Fatal(code)
	}
	if code, _ := call(t, tok, "GET", ts.URL+"/api/v1/me", nil, nil); code != 401 {
		t.Fatalf("disabled user's token works: %d", code)
	}

	// Lockout after repeated failures, even with the right password next.
	for range 5 {
		call(t, "", "POST", ts.URL+"/api/v1/login", map[string]string{"user": "bob", "password": "wrong password!"}, nil)
	}
	if code, _ := call(t, "", "POST", ts.URL+"/api/v1/login", map[string]string{"user": "bob", "password": "correct horse bob"}, nil); code != 429 {
		t.Fatalf("not locked: %d", code)
	}

	// The bootstrap token can be turned off only once an admin user exists.
	if code, _ := call(t, "t0ken", "PUT", ts.URL+"/api/v1/settings/bootstrap_token_disabled", map[string]string{"value": "true"}, nil); code != 400 {
		t.Fatalf("bootstrap disabled without an admin: %d", code)
	}
	mkUser(t, ts.URL, "root1", "admin")
	if code, _ := call(t, "t0ken", "PUT", ts.URL+"/api/v1/settings/bootstrap_token_disabled", map[string]string{"value": "true"}, nil); code != 204 {
		t.Fatal(code)
	}
	if code, _ := call(t, "t0ken", "GET", ts.URL+"/api/v1/clusters", nil, nil); code != 401 {
		t.Fatalf("bootstrap token still works: %d", code)
	}
	root := login(t, ts.URL, "root1", "")
	if code, _ := call(t, root, "GET", ts.URL+"/api/v1/users", nil, nil); code != 200 {
		t.Fatal(code)
	}
}

func TestTOTPLogin(t *testing.T) {
	ts := newServer(t)
	mkUser(t, ts.URL, "alice", "operator")
	s := login(t, ts.URL, "alice", "")
	code, out := call(t, s, "POST", ts.URL+"/api/v1/me/totp", nil, nil)
	if code != 200 || !strings.HasPrefix(out["uri"].(string), "otpauth://totp/") {
		t.Fatalf("enroll: %d %v", code, out)
	}
	sec, err := b32decode(out["secret"].(string))
	if err != nil {
		t.Fatal(err)
	}
	if code, _ := call(t, s, "POST", ts.URL+"/api/v1/me/totp/confirm", map[string]string{"code": "000000"}, nil); code != 400 {
		t.Fatalf("wrong code accepted: %d", code)
	}
	now := time.Now()
	if code, out := call(t, s, "POST", ts.URL+"/api/v1/me/totp/confirm", map[string]string{"code": totp.Code(sec, now)}, nil); code != 204 {
		t.Fatalf("confirm: %d %v", code, out)
	}
	if code, out := call(t, "", "POST", ts.URL+"/api/v1/login", map[string]string{"user": "alice", "password": "correct horse alice"}, nil); code != 401 || out["totp_required"] != true {
		t.Fatalf("login without a code: %d %v", code, out)
	}
	// The code used to confirm cannot be used again; the next one works.
	if code, _ := call(t, "", "POST", ts.URL+"/api/v1/login", map[string]string{"user": "alice", "password": "correct horse alice", "code": totp.Code(sec, now)}, nil); code != 401 {
		t.Fatalf("replayed code accepted: %d", code)
	}
	login(t, ts.URL, "alice", totp.Code(sec, now.Add(30*time.Second)))
	// An admin reset turns it off.
	if code, _ := call(t, "t0ken", "POST", ts.URL+"/api/v1/users/alice/reset-totp", nil, nil); code != 204 {
		t.Fatal(code)
	}
	login(t, ts.URL, "alice", "")
}

func TestFourEyes(t *testing.T) {
	ts := newServer(t)
	spec, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", spec, map[string]string{"If-Match": "0", "X-PGForge-Reason": "init"}); resp.StatusCode != 200 {
		t.Fatal(out)
	}
	// A cheap stand-in for a destructive route.
	const route = "PUT /api/v1/templates/{tname}"
	fourEyesRules[route] = func(s *Server, r *http.Request, _ []byte) (bool, string) {
		return true, "template " + r.PathValue("tname")
	}
	t.Cleanup(func() { delete(fourEyesRules, route) })
	body := []byte(`{"pg_major":18,"parameters":{"work_mem":"32MB"}}`)
	why := map[string]string{"If-Match": "0", "X-PGForge-Reason": "tuned profile"}

	// One approver: there is no second person, so it runs (and is audited).
	mkUser(t, ts.URL, "carol", "dba")
	carol := login(t, ts.URL, "carol", "")
	if code, out := call(t, carol, "PUT", ts.URL+"/api/v1/templates/solo", body, why); code != 200 {
		t.Fatalf("solo: %d %v", code, out)
	}

	mkUser(t, ts.URL, "dave", "dba")
	mkUser(t, ts.URL, "olga", "operator")
	dave, olga := login(t, ts.URL, "dave", ""), login(t, ts.URL, "olga", "")
	if _, out := call(t, carol, "GET", ts.URL+"/api/v1/me", nil, nil); out["four_eyes"] != true {
		t.Fatalf("four-eyes not active: %v", out)
	}
	if code, _ := call(t, carol, "PUT", ts.URL+"/api/v1/templates/dry?dry_run=1", body, why); code != 202 {
		t.Fatal("dry_run=1 passed a route that ignores it")
	}
	if code, _ := call(t, carol, "DELETE", ts.URL+"/api/v1/clusters/main/nodes/lb-b?dry_run=1", nil, nil); code == 202 {
		t.Fatal("a dry run was held")
	}
	code, out := call(t, carol, "PUT", ts.URL+"/api/v1/templates/held", body, why)
	if code != 202 || out["approval_required"] != true || out["approval"].(map[string]any)["summary"] != "template held" {
		t.Fatalf("not held: %d %v", code, out)
	}
	id := out["approval"].(map[string]any)["id"].(string)
	if code, _ := call(t, carol, "GET", ts.URL+"/api/v1/templates/held", nil, nil); code != 404 {
		t.Fatalf("held request ran: %d", code)
	}
	for who, tok := range map[string]string{"carol (self)": carol, "olga (no permission)": olga, "bootstrap": "t0ken"} {
		if code, _ := call(t, tok, "POST", ts.URL+"/api/v1/approvals/"+id+"/approve", nil, nil); code != 403 {
			t.Fatalf("%s approved: %d", who, code)
		}
	}
	if code, out := call(t, dave, "POST", ts.URL+"/api/v1/approvals/"+id+"/approve", map[string]string{"note": "checked"}, nil); code != 200 || out["version"] != float64(1) {
		t.Fatalf("approve: %d %v", code, out)
	}
	if code, _ := call(t, dave, "POST", ts.URL+"/api/v1/approvals/"+id+"/approve", nil, nil); code != 409 {
		t.Fatalf("approved twice: %d", code)
	}
	if code, out := call(t, carol, "GET", ts.URL+"/api/v1/approvals/"+id, nil, nil); code != 200 {
		t.Fatal(code)
	} else if a := out["approval"].(map[string]any); a["status"] != "approved" || a["approver"] != "dave" || !strings.HasPrefix(a["result"].(string), "200 ") {
		t.Fatalf("approval record: %v", a)
	}
	_, audit := call(t, "t0ken", "GET", ts.URL+"/api/v1/audit", nil, nil)
	got := map[string]bool{}
	for _, e := range audit["entries"].([]any) {
		m := e.(map[string]any)
		got[m["actor"].(string)+" "+m["action"].(string)] = true
	}
	for _, want := range []string{"carol approval.request", "dave approval.approved", "carol approval.skipped", "carol template.put"} {
		if !got[want] {
			t.Errorf("audit lacks %q", want)
		}
	}

	// Rejected and canceled requests never run.
	_, out = call(t, carol, "PUT", ts.URL+"/api/v1/templates/rej", body, why)
	id = out["approval"].(map[string]any)["id"].(string)
	if code, _ := call(t, dave, "POST", ts.URL+"/api/v1/approvals/"+id+"/reject", map[string]string{"note": "no"}, nil); code != 204 {
		t.Fatal(code)
	}
	_, out = call(t, carol, "PUT", ts.URL+"/api/v1/templates/can", body, why)
	id = out["approval"].(map[string]any)["id"].(string)
	if code, _ := call(t, dave, "DELETE", ts.URL+"/api/v1/approvals/"+id, nil, nil); code != 403 {
		t.Fatalf("someone else canceled: %d", code)
	}
	if code, _ := call(t, carol, "DELETE", ts.URL+"/api/v1/approvals/"+id, nil, nil); code != 204 {
		t.Fatal(code)
	}
	if code, _ := call(t, dave, "POST", ts.URL+"/api/v1/approvals/"+id+"/approve", nil, nil); code != 409 {
		t.Fatalf("canceled request approved: %d", code)
	}

	// An approval is not used up when the operation could not start (this
	// server has no agent connections).
	code, out = call(t, carol, "PUT", ts.URL+"/api/v1/clusters/main/etcd", []byte(`{"members":["pg-node1","pg-node2","repo"]}`), why)
	if code != 202 {
		t.Fatalf("etcd change: %d %v", code, out)
	}
	id = out["approval"].(map[string]any)["id"].(string)
	for range 2 {
		if code, out := call(t, dave, "POST", ts.URL+"/api/v1/approvals/"+id+"/approve", nil, nil); code != 503 {
			t.Fatalf("approve without agents: %d %v", code, out)
		}
		if _, out := call(t, carol, "GET", ts.URL+"/api/v1/approvals/"+id, nil, nil); out["approval"].(map[string]any)["status"] != "pending" {
			t.Fatalf("the approval is used up: %v", out["approval"])
		}
	}
	for _, n := range []string{"rej", "can"} {
		if code, _ := call(t, carol, "GET", ts.URL+"/api/v1/templates/"+n, nil, nil); code != 404 {
			t.Fatalf("%s ran", n)
		}
	}
}

func b32decode(s string) ([]byte, error) {
	return base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(s)
}
