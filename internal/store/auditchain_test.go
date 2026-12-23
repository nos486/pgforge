package store

import (
	"context"
	"fmt"
	"sync"
	"testing"
)

func TestAuditEntriesOfTheSameMoment(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	other, err := Open(dir) // pgforge on the command line, next to the controller
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	gone, cancel := context.WithCancel(ctx)
	cancel()
	var wg sync.WaitGroup
	errs := make(chan error, 1000)
	for g, st := range []*Store{s, s, s, s, other} {
		wg.Go(func() {
			for i := range 40 {
				if err := st.Audit(gone, "a", "x", "t", fmt.Sprint(g, i)); err != nil {
					errs <- err
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if v, err := s.VerifyAuditChain(ctx); err != nil || !v.OK || v.Overlaps != 0 || v.Checked != 200 {
		t.Fatalf("%+v %v", v, err)
	}
}

func TestAuditOverlapOfAnOlderVersion(t *testing.T) {
	ctx := context.Background()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	put := func(prev string) string {
		ts := now()
		h := auditHash(prev, ts, "a", "x", "t", "d")
		if _, err := s.db.ExecContext(ctx, `INSERT INTO audit(ts,actor,action,target,detail,prev_hash,hash) VALUES(?,?,?,?,?,?,?)`, ts, "a", "x", "t", "d", prev, h); err != nil {
			t.Fatal(err)
		}
		return h
	}
	one := put("")
	two := put(one)
	put(one) // read the last hash before two was there
	put(two) // and this one before three was
	if err := s.Audit(ctx, "a", "x", "t", "d"); err != nil {
		t.Fatal(err)
	}
	if v, err := s.VerifyAuditChain(ctx); err != nil || !v.OK || v.Overlaps != 2 || v.Checked != 5 {
		t.Fatalf("%+v %v", v, err)
	}
	if _, err := s.db.ExecContext(ctx, `DELETE FROM audit WHERE id=2`); err != nil {
		t.Fatal(err)
	}
	if id, err := s.VerifyAudit(ctx); err == nil || id != 4 {
		t.Fatalf("a removed entry was not found: %d %v", id, err)
	}
}

func TestNoOverlapAfterTheStrictEntry(t *testing.T) {
	ctx := context.Background()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	put := func(prev string) string {
		ts := now()
		h := auditHash(prev, ts, "a", "x", "t", "d")
		if _, err := s.db.ExecContext(ctx, `INSERT INTO audit(ts,actor,action,target,detail,prev_hash,hash) VALUES(?,?,?,?,?,?,?)`, ts, "a", "x", "t", "d", prev, h); err != nil {
			t.Fatal(err)
		}
		return h
	}
	one := put("")
	put(one)
	put(one) // an older version
	for range 2 {
		if err := s.StrictAudit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if v, err := s.AuditStatus(ctx); err != nil || !v.OK || v.Overlaps != 1 || v.Checked != 4 {
		t.Fatalf("%+v %v", v, err)
	}
	id, hash, err := s.AuditHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Audit(ctx, "a", "x", "t", "d"); err != nil {
		t.Fatal(err)
	}
	if v, err := s.AuditStatus(ctx); err != nil || !v.OK || v.Checked != 5 { // only the new one is read
		t.Fatalf("%+v %v", v, err)
	}
	put(hash) // somebody adds an entry to the file
	for _, check := range []func(context.Context) (AuditVerification, error){s.AuditStatus, s.VerifyAuditChain} {
		if v, err := check(ctx); err != nil || v.OK || v.BrokenAt != 6 {
			t.Fatalf("%+v %v", v, err)
		}
	}
	c, err := s.AuditChainAfter(ctx, id, hash) // the export goes on after the strict entry
	if err != nil {
		t.Fatal(err)
	}
	l, err := s.AuditAfter(ctx, id, 10)
	if err != nil || len(l) != 2 || !c.Next(l[0]) || c.Next(l[1]) {
		t.Fatalf("%+v %v", l, err)
	}
}
