package agent

import (
	"strings"
	"testing"
)

func TestMigrationWALPause(t *testing.T) {
	const gb = 1 << 30
	for _, c := range []struct {
		name string
		w    migrationWAL
		want string
	}{
		{"quiet", migrationWAL{Limit: 50 * gb}, ""},
		{"before pgBackRest drops WAL", migrationWAL{Archive: 11 * gb, Limit: 50 * gb}, "backup repository"},
		{"before a replica is lost", migrationWAL{Archive: gb, Behind: 26 * gb, Slot: "pg_node3", Limit: 50 * gb}, "pg_node3"},
		{"a small limit", migrationWAL{Behind: 6 * gb, Slot: "a", Limit: 10 * gb}, "behind"},
		{"no limit", migrationWAL{Behind: 33 * gb, Slot: "a", Limit: -1}, "behind"},
		{"commits wait", migrationWAL{Sync: gb, Limit: 50 * gb}, "synchronous"},
		{"no limit, close", migrationWAL{Behind: 20 * gb, Limit: -1}, ""},
	} {
		if got := c.w.why(20 * gb); (got == "") != (c.want == "") || !strings.Contains(got, c.want) {
			t.Errorf("%s: %q", c.name, got)
		}
	}
	if n := archiveQueueMax([]byte("[global]\narchive-async=y\narchive-push-queue-max=5GiB\n")); n != 5*gb {
		t.Error(n)
	}
	if n := archiveQueueMax(nil); n != 20*gb {
		t.Error(n)
	}
}
