package tune

import "testing"

func TestRecommendTable(t *testing.T) {
	cases := map[int]struct{ sb, mwp string }{
		8 * 1024:      {"2GB", "23"},
		16 * 1024:     {"4GB", "27"},
		32 * 1024:     {"8GB", "39"},
		64 * 1024:     {"16GB", "43"},
		128 * 1024:    {"32GB", "59"},
		256 * 1024:    {"64GB", "83"},
		64*1024 - 300: {"16GB", "43"}, // hosts report a bit under nominal
	}
	for ram, want := range cases {
		r := Recommend(ram)
		if r["shared_buffers"] != want.sb || r["max_worker_processes"] != want.mwp {
			t.Errorf("ram=%d: shared_buffers=%s mwp=%s, want %s/%s", ram, r["shared_buffers"], r["max_worker_processes"], want.sb, want.mwp)
		}
	}
}

func TestRecommendationsAreValid(t *testing.T) {
	for _, gb := range []int{8, 16, 32, 64, 128, 256} {
		p := Recommend(gb * 1024)
		for _, is := range Validate(p, gb*1024) {
			if is.Level == Blocker {
				t.Errorf("%dGB: recommended set has blocker %+v", gb, is)
			}
		}
	}
}

func TestParseBytes(t *testing.T) {
	cases := []struct {
		v    string
		base int64
		want int64
	}{
		{"16GB", 8192, 16 << 30},
		{"32MB", 1024, 32 << 20},
		{"1024", 8192, 8 << 20},
		{"64kB", 1024, 64 << 10},
	}
	for _, c := range cases {
		got, err := ParseBytes(c.v, c.base)
		if err != nil || got != c.want {
			t.Errorf("ParseBytes(%q)=%d,%v want %d", c.v, got, err, c.want)
		}
	}
	if _, err := ParseBytes("12XB", 1); err == nil {
		t.Error("expected unit error")
	}
}

func TestMemoryBlocker(t *testing.T) {
	p := Recommend(64 * 1024)
	p["work_mem"] = "256MB" // 300 × 256MB × 2 = 150GB
	e, err := EstimateMemory(p, 64*1024)
	if err != nil {
		t.Fatal(err)
	}
	if e.Level != Blocker {
		t.Fatalf("expected blocker, got %+v", e)
	}
}

func TestWorkerFormula(t *testing.T) {
	p := map[string]string{"max_worker_processes": "20", "max_parallel_workers": "16", "timescaledb.max_background_workers": "16"}
	found := false
	for _, is := range Validate(p, 0) {
		if is.Param == "max_worker_processes" && is.Level == Blocker {
			found = true
		}
	}
	if !found {
		t.Fatal("expected worker blocker")
	}
}

func TestFsyncBlocked(t *testing.T) {
	is := Validate(map[string]string{"fsync": "off", "max_worker_processes": "64"}, 0)
	if len(is) == 0 || is[0].Level != Blocker {
		t.Fatalf("fsync=off must be blocked: %+v", is)
	}
}

// The first setup proposes these values, and a layout over the memory limit
// cannot be installed.
func TestRecommendFitsEverySize(t *testing.T) {
	for _, mb := range []int{1900, 2706, 3915, 5900, 7900, 15900, 31900, 64000, 128000, 257000} {
		e, err := EstimateMemory(Recommend(mb), mb)
		if err != nil || e.Level == Blocker {
			t.Errorf("%d MB: %v %+v", mb, err, e)
		}
	}
}

// What real machines report: a few percent below the size on the label.
func TestStarting(t *testing.T) {
	for ram, want := range map[int]string{63500: "16GB", 62800: "16GB", 128600: "32GB", 125700: "32GB", 31800: "8GB", 48000: "8GB"} {
		if got := Starting(ram)["shared_buffers"]; got != want {
			t.Errorf("%d MB: shared_buffers %s, want %s", ram, got, want)
		}
	}
}

func TestShmMB(t *testing.T) {
	for ram, want := range map[int]int{0: 2048, 7900: 2048, 31800: 4096, 63500: 8192, 128600: 16384, 48000: 5120, 2 << 20: 65536} {
		if got := ShmMB(ram); got != want {
			t.Errorf("%d MB: %d, want %d", ram, got, want)
		}
	}
}
