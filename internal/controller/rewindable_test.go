package controller

import (
	"strings"
	"testing"
)

func TestRewindable(t *testing.T) {
	const (
		one  = "00000001.history"
		a2   = "00000002.history\n1\t0/5000000\tno recovery target specified"
		b2   = "00000002.history\n1\t0/6000000\tno recovery target specified"
		a3   = "00000003.history\n1\t0/5000000\tx\n\n2\t0/7000000\tx"
		a3b  = "00000003.history\n1\t0/5000000\tx\n2\t0/8000000\tx"
		aTen = "0000000A.history\n1\t0/5000000\tx\n2\t0/7000000\tx\n9\t0/9000000\tx"
	)
	for _, x := range []struct {
		why, old, now string
		mark          *superseded
		refused       string
	}{
		{"it never came back", one, a2, &superseded{Timeline: 1}, ""},
		{"the same, timeline not recorded", one, a2, &superseded{}, ""},
		{"it came back, another position", b2, a2, &superseded{Timeline: 1}, "timeline 2 after"},
		{"it came back, the same position", a2, a2, &superseded{Timeline: 1}, "from the same position"},
		{"a new timeline does not help there", a2, a3, &superseded{Timeline: 1}, "from the same position"},
		{"a new timeline helps", b2, a3, &superseded{Timeline: 1}, ""},
		{"both on timeline 2 before", a2, a3, &superseded{Timeline: 2}, ""},
		{"the same, not recorded", a2, a3, &superseded{}, "from the same position"},
		{"both to 3 from 2", a3b, a3, &superseded{Timeline: 2}, "timeline 3 after"},
		{"the old one went on further", aTen, a2, &superseded{Timeline: 1}, "from the same position"},
		{"always a DR site", a2, a3, nil, ""},
		{"always a DR site, nothing parted", a2, a2, nil, ""},
	} {
		err := rewindable(parseHistory(x.old), parseHistory(x.now), x.mark, "dr")
		if x.refused == "" && err != nil || x.refused != "" && (err == nil || !strings.Contains(err.Error(), x.refused)) {
			t.Errorf("%s: %v", x.why, err)
		}
	}
	if l := parseHistory(aTen); len(l) != 4 || l[3] != (timeline{10, "0/9000000"}) || l[0] != (timeline{1, ""}) {
		t.Errorf("%+v", l)
	}
}
