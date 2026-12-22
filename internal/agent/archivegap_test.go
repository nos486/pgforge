package agent

import (
	"strings"
	"testing"
	"time"
)

func TestArchiveGap(t *testing.T) {
	p := &PITR{B: newBackup(t, &fakeExec{})}
	repo := fakeRepo{t, p.B.Root}
	diff := t0.Add(20 * time.Hour) // the newest backup, it starts in segment 0xF3
	for i := uint64(3); i <= 0x110; i++ {
		if i == 0x50 || i == 0xF8 || i == 0xF9 { // 0x50 is before the newest backup
			continue
		}
		repo.seg("00000001", i, diff.Add(time.Duration(i)*time.Second))
	}
	now := diff.Add(time.Hour)
	repo.seg("00000001", 0x112, now.Add(-time.Minute)) // 0x111 may still arrive
	gap, ok, err := p.archiveGap("pgf-main", pitrInfo(), now)
	if err != nil || !ok || gap.Missing != 2 || gap.First != segName("", 0xF8) {
		t.Fatalf("%+v %v %v", gap, ok, err)
	}
	if gap, _, _ = p.archiveGap("pgf-main", pitrInfo(), now.Add(time.Hour)); gap.Missing != 3 {
		t.Fatalf("0x111 never came: %+v", gap)
	}
	repo.seg("00000002", 0xF8, now) // the new primary archived it on its timeline
	repo.seg("00000002", 0xF9, now)
	if gap, _, _ = p.archiveGap("pgf-main", pitrInfo(), now); gap.Missing != 0 {
		t.Fatalf("%+v", gap)
	}
	if _, ok, err := p.archiveGap("pgf-main", nil, now); ok || err != nil {
		t.Fatal("no backup, nothing to compare")
	}
	var b strings.Builder
	p.B.writeArchiveGap(&b)
	if b.Len() != 0 {
		t.Fatal("no metric before the first check")
	}
	p.B.gap = &ArchiveGap{Missing: 2}
	if p.B.writeArchiveGap(&b); !strings.Contains(b.String(), "\npgforge_archive_missing_segments 2\n") {
		t.Fatal(b.String())
	}
}
