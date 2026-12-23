package agent

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type otherVersionExec struct {
	fakeExec
	warn string
}

func (x *otherVersionExec) Exec(ctx context.Context, name string, args ...string) (string, error) {
	out, err := x.fakeExec.Exec(ctx, name, args...)
	if args[len(args)-1] == "check" {
		return x.warn, errors.New("exit status 39")
	}
	return out, err
}

func TestCheckLeavesOutAnotherVersion(t *testing.T) {
	for warn, again := range map[string]bool{
		"P00   WARN: unable to check pg1: [ProtocolError] expected value '2.60.2' for greeting key 'version' but got '2.60.1'": true,
		"P00   WARN: unable to check pg1: [HostConnectError] timeout":                                                          false,
	} {
		x := &otherVersionExec{warn: warn}
		b := newBackup(t, &x.fakeExec)
		b.X = x
		run, err := b.Start(context.Background(), BackupRequest{Kind: KindCheck, Wait: true}, "controller")
		if err != nil {
			t.Fatal(err)
		}
		l := x.lines()
		if run.OK != again || strings.HasSuffix(l[len(l)-1], "check pgf-main check 1") != again {
			t.Errorf("%s: %+v %q", warn, run, l[len(l)-1])
		}
	}
}

func TestCheckSkipsServersThatAreOff(t *testing.T) {
	x := &fakeExec{}
	if _, err := newBackup(t, x).Start(context.Background(), BackupRequest{Kind: KindStanzaCreate, Wait: true, Skip: []string{"10.0.0.1"}}, "controller"); err != nil {
		t.Fatal(err)
	}
	if l := x.lines(); !strings.HasSuffix(l[len(l)-1], "stanza-create pgf-main stanza-create 10.0.0.1") {
		t.Error(l)
	}
}
