package agent

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLocateWAL(t *testing.T) {
	root := t.TempDir()
	data, wal := filepath.Join(root, pgDataHost), filepath.Join(root, walDir)
	for _, d := range []string{data, filepath.Join(wal, "pg18")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	link := filepath.Join(data, "pg_wal")
	for _, x := range []struct {
		name, link, dir, target string
		inData                  bool
	}{
		{"no data yet", "", "/" + walDir, walMountContainer + "/pg18", false},
		{"mount point", walMountContainer, "/" + walDir, walMountContainer + "/pg18", false},
		{"own directory", walMountContainer + "/pg17", "/" + walDir + "/pg17", walMountContainer + "/pg17", false},
		{"plain directory", "-", pgDataHost + "/pg_wal", walMountContainer + "/pg18", true},
	} {
		_ = os.RemoveAll(link)
		switch x.link {
		case "":
		case "-":
			_ = os.Mkdir(link, 0o755)
		default:
			_ = os.Symlink(x.link, link)
		}
		loc := locateWAL(root)
		if loc.Dir != x.dir || loc.InData != x.inData || loc.OtherDisk {
			t.Errorf("%s: %+v", x.name, loc)
		}
		if got := walTarget(root, 18); got != x.target {
			t.Errorf("%s: target %s", x.name, got)
		}
		if f, ok := loc.finding(); ok != x.inData || ok && f.Level != "info" {
			t.Errorf("%s: %v %v", x.name, f, ok)
		}
	}
	// A directory in use belongs to data an upgrade has set aside.
	_ = os.WriteFile(filepath.Join(wal, "pg18", "x"), nil, 0o600)
	if got := walTarget(root, 18); got != walMountContainer+"/pg18-2" {
		t.Error(got)
	}
}
