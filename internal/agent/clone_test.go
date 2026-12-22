package agent

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCloneProgress(t *testing.T) {
	for out, want := range map[string]CloneProgress{
		"": {},
		"restore 1766435000 2\nerror 2026-12-22 20:00:00.000 P00  ERROR: [039]: unexpected eof\nlock {\"execId\":\"1-ab\",\"pctCplt\":2500,\"pid\":7,\"sz\":4096,\"szCplt\":1024}\nlast \n": {
			Method: "restore", Since: time.Unix(1766435000, 0).UTC(), Done: 1024, Total: 4096, Stops: 2, LastError: "[039]: unexpected eof"},
		// Between two tries pgBackRest holds no lock.
		"restore 1766435000 1\nerror \nlast \n": {Method: "restore", Since: time.Unix(1766435000, 0).UTC(), Stops: 1},
		"basebackup 1766435000 0\nerror \nlast  1048576/2097152 kB (50%), 0/1 tablespace (.../base/5/16384)\n": {
			Method: "basebackup", Since: time.Unix(1766435000, 0).UTC(), Done: 1 << 30, Total: 2 << 30},
	} {
		o := &Ops{X: &fakeExec{out: map[string]string{"docker exec -u postgres postgres sh -c": out}}}
		p, err := o.Clone(context.Background())
		if err != nil || *p != want {
			t.Errorf("%q:\n got %+v %v\nwant %+v", out, p, err, want)
		}
	}
	if _, err := (&Ops{X: &fakeExec{fail: map[string]error{"docker exec": errors.New("no such container")}}}).Clone(context.Background()); err == nil {
		t.Error("no error without the container")
	}
}
