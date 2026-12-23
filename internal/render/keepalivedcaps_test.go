package render

import (
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

func TestKeepalivedMayRunItsCheck(t *testing.T) {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	files, err := Server(c, c.With(spec.RoleLB)[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if f.Path == "/app/keepalived/docker-compose.yml" {
			if !strings.Contains(string(f.Content), "NET_RAW, SETGID]") {
				t.Error(string(f.Content))
			}
			return
		}
	}
	t.Error("no compose file")
}
