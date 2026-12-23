package agent

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestOtherData(t *testing.T) {
	ctx := context.Background()
	mine := DataIdentity{SystemID: 7586, Major: 17, Bytes: 1000}
	for _, c := range []struct {
		name    string
		major   int
		id      uint64
		control string // its file name, "" is none
		ready   string // pg_isready
		free    uint64
		check   bool
		moved   bool
		want    string // in the detail or the error
	}{
		{name: "data of the new major", major: 18, id: 7587, control: "pg_control", ready: "2", free: 5000, moved: true, want: "pgdata.pg18"},
		{name: "only a look", major: 18, id: 7587, control: "pg_control", free: 5000, check: true, want: "moved aside before"},
		{name: "same major, other cluster", major: 17, id: 7587, control: "pg_control", free: 5000, moved: true, want: "pgdata.pg17"},
		{name: "upgraded with links", major: 16, id: 7585, control: "pg_control.old", free: 5000, moved: true, want: "pgdata.pg16"},
		{name: "a member that runs", major: 17, id: 7586, control: "pg_control", ready: "0", free: 5000},
		{name: "a copy that is not complete", major: 17, free: 5000},
		{name: "empty", free: 5000},
		{name: "another cluster runs", major: 18, id: 7587, control: "pg_control", ready: "0", free: 5000, want: "PGForge does not stop it"},
		{name: "it starts", major: 18, id: 7587, control: "pg_control", ready: "1", free: 5000, want: "PGForge does not stop it"},
		{name: "no room", major: 18, id: 7587, control: "pg_control", free: 1050, want: "no room"},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			cur := filepath.Join(root, pgDataHost)
			if err := os.MkdirAll(filepath.Join(cur, "global"), 0o700); err != nil {
				t.Fatal(err)
			}
			if c.major != 0 {
				_ = os.WriteFile(filepath.Join(cur, "PG_VERSION"), []byte(strconv.Itoa(c.major)+"\n"), 0o600)
			}
			if c.control != "" {
				_ = os.WriteFile(filepath.Join(cur, "global", c.control), append(binary.NativeEndian.AppendUint64(nil, c.id), 1, 2, 3), 0o600)
			}
			x := &fakeExec{out: map[string]string{"docker exec -u postgres postgres sh": c.ready + "\n"}}
			u := &Upgrade{B: &Backup{X: x, Root: root, Statfs: func(string) (FSUsage, error) { return FSUsage{AvailBytes: c.free}, nil }}}
			downs := 0
			res, err := u.OtherData(ctx, OtherDataRequest{DataIdentity: mine, Check: c.check}, func(context.Context) error { downs++; return nil })
			text := ""
			if err != nil {
				text = err.Error()
			} else {
				text = res.Detail
			}
			if !strings.Contains(text, c.want) || c.want == "" && text != "" {
				t.Fatalf("%q", text)
			}
			_, gone := os.Stat(filepath.Join(cur, "PG_VERSION"))
			if moved := downs == 1; moved != c.moved || c.moved && gone == nil || !c.moved && c.major != 0 && gone != nil {
				t.Fatalf("stopped %d times, %v", downs, gone)
			}
			if _, err := os.Stat(cur); err != nil {
				t.Fatal(err)
			}
		})
	}
}
