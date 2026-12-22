package store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCopyBeforeUpdateAndUndo(t *testing.T) {
	ctx, dir, now := context.Background(), t.TempDir(), time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	set := func(v string) {
		t.Helper()
		st, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		if err := st.PutSetting(ctx, "k", v, "t"); err != nil {
			t.Fatal(err)
		}
	}
	get := func() string {
		t.Helper()
		st, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		v, err := st.Setting(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	update := func(v string, want bool) *UpdateCopy {
		t.Helper()
		now = now.Add(time.Hour)
		c, err := CopyBeforeUpdate(ctx, dir, v, now)
		if err != nil {
			t.Fatal(err)
		}
		if (c != nil) != want {
			t.Fatalf("version %s: copy %+v, want one: %v", v, c, want)
		}
		return c
	}
	update("1.0", false) // the first start: nothing to copy
	set("one")
	update("1.0", false)
	c := update("1.1", true)
	if c.Version != "1.0" || StateVersion(dir) != "1.1" {
		t.Fatalf("%+v, state %s", c, StateVersion(dir))
	}
	set("two")
	now = now.Add(time.Hour)
	kept, err := UndoUpdate(ctx, dir, *c, now)
	if err != nil {
		t.Fatal(err)
	}
	if get() != "one" || StateVersion(dir) != "1.0" || kept.Version != "1.1" {
		t.Fatalf("after undo: %q, state %s, kept %+v", get(), StateVersion(dir), kept)
	}
	// Back again to what the undo replaced.
	if _, err := UndoUpdate(ctx, dir, *kept, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if get() != "two" {
		t.Fatal(get())
	}
	for i := range 5 {
		update(fmt.Sprintf("2.%d", i), true)
	}
	if l, _ := UpdateCopies(dir); len(l) != keepCopies || l[0].Version != "2.3" {
		t.Fatalf("%+v", l)
	}
	if m, _ := filepath.Glob(filepath.Join(dir, CopiesDir, "*.tmp")); len(m) > 0 {
		t.Fatal(m)
	}
	// A state from before the version was recorded.
	os.Remove(filepath.Join(dir, versionFile))
	if c := update("3.0", true); c.Version != "unknown" {
		t.Fatalf("%+v", c)
	}
}
