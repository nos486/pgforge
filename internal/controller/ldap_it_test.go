package controller

import (
	"os"
	"testing"
)

// TestLDAPLive runs against a real directory (slapd with ldaps):
//
//	PGFORGE_IT_LDAP=ldaps://127.0.0.1:1636 PGFORGE_IT_LDAP_CA=/tmp/ldap/cert.pem
//
// The directory has uid=lena (password lena-secret-pw, description naming
// the dbas group) and uid=omar (in no group) under ou=people,dc=example,dc=org.
func TestLDAPLive(t *testing.T) {
	url := os.Getenv("PGFORGE_IT_LDAP")
	if url == "" {
		t.Skip("set PGFORGE_IT_LDAP to run against a directory")
	}
	ca, err := os.ReadFile(os.Getenv("PGFORGE_IT_LDAP_CA"))
	if err != nil {
		t.Fatal(err)
	}
	ts := newServer(t)
	cfg := map[string]any{
		"enabled": true, "url": url, "ca_pem": string(ca),
		"bind_dn": "cn=admin,dc=example,dc=org", "bind_password": "adminpw",
		"base_dn": "ou=people,dc=example,dc=org", "user_filter": "(&(objectClass=inetOrgPerson)(uid=%s))",
		"group_attribute": "description",
		"role_groups":     map[string]string{"dba": "CN=DBAs,ou=groups,dc=example,dc=org", "admin": "cn=admins,ou=groups,dc=example,dc=org"},
	}
	if code, out := call(t, "t0ken", "POST", ts.URL+"/api/v1/settings/ldap/test", map[string]any{"config": cfg}, nil); code != 200 || out["ok"] != true {
		t.Fatalf("connection test: %d %v", code, out)
	}
	if code, out := call(t, "t0ken", "POST", ts.URL+"/api/v1/settings/ldap/test", map[string]any{"config": cfg, "user": "lena", "password": "lena-secret-pw"}, nil); code != 200 || out["role"] != "dba" {
		t.Fatalf("user test: %d %v", code, out)
	}
	if code, out := call(t, "t0ken", "PUT", ts.URL+"/api/v1/settings/ldap", cfg, nil); code != 204 {
		t.Fatalf("save: %d %v", code, out)
	}
	if _, out := call(t, "t0ken", "GET", ts.URL+"/api/v1/settings/ldap", nil, nil); out["bind_password"] != nil || out["has_bind_password"] != true {
		t.Fatalf("the bind password leaked or was lost: %v", out)
	}

	code, out := call(t, "", "POST", ts.URL+"/api/v1/login", map[string]string{"user": "lena", "password": "lena-secret-pw"}, nil)
	if code != 200 || out["role"] != "dba" {
		t.Fatalf("ldap login: %d %v", code, out)
	}
	if _, me := call(t, out["token"].(string), "GET", ts.URL+"/api/v1/me", nil, nil); me["source"] != "ldap" {
		t.Fatalf("me: %v", me)
	}
	for name, pw := range map[string]string{"lena": "wrong", "omar": "omar-secret-pw", "nobody": "x", "lena)(uid=*": "x"} {
		if code, out := call(t, "", "POST", ts.URL+"/api/v1/login", map[string]string{"user": name, "password": pw}, nil); code != 401 {
			t.Fatalf("%s logged in: %d %v", name, code, out)
		}
	}
	// A local account of the same name is never taken over by the directory.
	mkUser(t, ts.URL, "omar", "viewer")
	if code, _ := call(t, "", "POST", ts.URL+"/api/v1/login", map[string]string{"user": "omar", "password": "omar-secret-pw"}, nil); code != 401 {
		t.Fatal("ldap password opened a local account")
	}
}
