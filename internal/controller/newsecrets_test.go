package controller

import (
	"context"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/ctlbackup"
	"github.com/nos486/pgforge/internal/store"
)

func TestNewSecretsAreBackedUpOnce(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	k, err := ctlbackup.GenerateRecoveryKey()
	if err != nil {
		t.Fatal(err)
	}
	b := &ctlbackup.Scheduler{Store: st, Recipient: k.Public(), Dir: t.TempDir(), DataDir: t.TempDir()}
	s := &Server{Store: st, CtlBackup: b}
	s.BackupNewSecrets(50 * time.Millisecond)
	if err := st.EnsureSecrets(context.Background(), "main", []string{"a", "b"}); err != nil {
		t.Fatal(err)
	}
	for i := 0; b.Last() == nil && i < 200; i++ {
		time.Sleep(10 * time.Millisecond)
	}
	if l := b.Last(); l == nil || l.Actor != "system" {
		t.Fatalf("%+v", l)
	}
}
