package store

import (
	"context"
	"testing"
	"time"
)

func TestNewPasswordEndsSessions(t *testing.T) {
	ctx := context.Background()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.PutUser(ctx, User{Name: "ana", Role: "admin"}, "first-password-1", "admin"); err != nil {
		t.Fatal(err)
	}
	session := func(kind string) string {
		tok, _, err := s.NewSession(ctx, "ana", kind, "", time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	works := func(tok string) bool {
		_, err := s.LookupSession(ctx, tok, 0)
		return err == nil
	}
	mine, stolen, script := session("session"), session("session"), session("token")
	// A change of the role leaves everybody signed in.
	if err := s.PutUser(ctx, User{Name: "ana", Role: "dba"}, "", "admin"); err != nil || !works(stolen) {
		t.Fatal("signed out by a new role", err)
	}
	if err := s.ChangePassword(ctx, "ana", "second-password-2", mine); err != nil {
		t.Fatal(err)
	}
	if !works(mine) || works(stolen) || !works(script) {
		t.Errorf("own change: mine %v, another %v, token %v", works(mine), works(stolen), works(script))
	}
	if _, err := s.CheckLogin(ctx, "ana", "second-password-2"); err != nil {
		t.Error(err)
	}
	if u, _ := s.GetUser(ctx, "ana"); u == nil || u.Role != "dba" {
		t.Errorf("role: %+v", u)
	}
	if err := s.PutUser(ctx, User{Name: "ana", Role: "dba"}, "third-password-33", "admin"); err != nil || works(mine) {
		t.Error("a password set by an admin leaves the old session", err)
	}
}
