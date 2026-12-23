package agent

import "testing"

// Two clusters of one backup server start their side restores together.
func TestSidePortIsKept(t *testing.T) {
	a, err := sidePort(0, "a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := sidePort(0, "b")
	if err != nil || a == b {
		t.Fatalf("both got %d: %v", a, err)
	}
	if _, err := sidePort(a, "c"); err == nil {
		t.Fatalf("port %d was given twice", a)
	}
	freeSidePort("a")
	if c, err := sidePort(a, "c"); err != nil || c != a {
		t.Fatalf("a freed port is not given again: %d %v", c, err)
	}
	freeSidePort("b")
	freeSidePort("c")
}
