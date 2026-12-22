package agent

import (
	"context"
	"slices"
	"testing"
)

func TestComposeRecreates(t *testing.T) {
	x := &fakeExec{out: map[string]string{}}
	o := &Ops{X: x}
	for out, want := range map[string][]string{
		" Container pgbackrest-server Running \n Container postgres Recreate \n Container postgres Recreated \n Container postgres Started \n": {"postgres"},
		" DRY-RUN MODE -  Container postgres  Recreate\n DRY-RUN MODE -  Container pgbackrest-server  Recreate\n":                              {"postgres", "pgbackrest-server"},
		" Container postgres Running \n": {},
	} {
		x.out["sh -c"] = out
		got, err := o.ComposeRecreates(context.Background(), "postgres")
		if err != nil || !slices.Equal(got, want) {
			t.Errorf("%q: %v %v", out, got, err)
		}
	}
	x.out["sh -c"] = "something else"
	if _, err := o.ComposeRecreates(context.Background(), "postgres"); err == nil {
		t.Error("output without containers accepted")
	}
	if _, err := o.ComposeRecreates(context.Background(), "../etc"); err == nil {
		t.Error("unmanaged project accepted")
	}
}
