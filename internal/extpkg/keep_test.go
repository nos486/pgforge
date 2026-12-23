package extpkg_test

import (
	"bytes"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/extpkg"
	"github.com/nos486/pgforge/internal/extpkg/exttest"
)

func layers(l ...[]byte) func() (io.ReadCloser, error) {
	return func() (io.ReadCloser, error) {
		if len(l) == 0 {
			return nil, io.EOF
		}
		b := l[0]
		l = l[1:]
		return io.NopCloser(bytes.NewReader(b)), nil
	}
}

func TestKeepTimescale(t *testing.T) {
	const lib = "usr/lib/postgresql/18/lib/"
	files := exttest.ImageFiles(18, nil, map[string]string{"libc6": "2.41-12+deb13u1", "libicu76": "76.1-4", "libicu-dev": "1-1"})
	for _, f := range []string{"timescaledb.so", "timescaledb-2.24.0.so", "timescaledb-tsl-2.24.0.so", "timescaledb-2.23.1.so", "vector.so"} {
		files[lib+f] = f
	}
	files["usr/lib/postgresql/17/lib/timescaledb-2.20.0.so"] = "17"
	base := exttest.Tar(t, files)
	gone := exttest.Tar(t, map[string]string{lib + ".wh.timescaledb-2.23.1.so": ""})

	p, err := extpkg.ReadProfile(layers(base, gone))
	if err != nil {
		t.Fatal(err)
	}
	if v := p.Timescale(18); !slices.Equal(v, []string{"2.24.0"}) {
		t.Fatalf("versions %v", v)
	}
	if c, icu := p.CollationLibraries(); c != "2.41" || icu != "76.1" {
		t.Fatalf("glibc %q, ICU %q", c, icu)
	}

	b, err := extpkg.KeepTimescale(layers(base, gone), 18, "2.24.0", "amd64", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if !b.Kept() || !slices.Equal(b.Libraries, []string{"timescaledb-2.24.0", "timescaledb-tsl-2.24.0"}) || !slices.Equal(b.Timescale(18), []string{"2.24.0"}) || b.Timescale(17) != nil {
		t.Fatalf("%+v", b.Package)
	}
	again, err := extpkg.KeepTimescale(layers(base), 18, "2.24.0", "amd64", t.TempDir())
	if err != nil || again.Digest != b.Digest {
		t.Fatalf("another layer the second time: %v", err)
	}
	if _, err := extpkg.KeepTimescale(layers(base, gone), 18, "2.23.1", "amd64", t.TempDir()); err == nil || !strings.Contains(err.Error(), "2.23.1") {
		t.Fatalf("%v", err)
	}
}

func TestUpstream(t *testing.T) {
	for in, want := range map[string]string{"2.41-12+deb13u1": "2.41", "1:2.3-4-5": "2.3-4", "76.1": "76.1"} {
		if got := extpkg.Upstream(in); got != want {
			t.Errorf("%s: %s", in, got)
		}
	}
}
