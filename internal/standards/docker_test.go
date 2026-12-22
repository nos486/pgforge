package standards

import (
	"strings"
	"testing"
)

func TestDockerStorageKept(t *testing.T) {
	for out, want := range map[string]*DockerStorage{
		"none\n":                          nil,
		"":                                nil,
		"/var/lib/docker overlayfs 0 0\n": nil,
		"/app/docker/data overlay2 5 9\n{\"data-root\":\"/app/docker/data\"}":              nil,
		"/var/lib/docker overlayfs 5 9\n":                                                  {Root: "/var/lib/docker"},
		"/srv/d overlay2 0 3\n{\"storage-driver\":\"overlay2\",\"features\":{\"x\":true}}": {Root: "/srv/d", Driver: "overlay2"},
	} {
		got := ParseDockerStorage(out)
		if (got == nil) != (want == nil) || got != nil && (got.Root != want.Root || got.Driver != want.Driver) {
			t.Errorf("%q: %+v, want %+v", out, got, want)
		}
	}
	c := load(t)
	files, _, err := Files(c, Host{Server: c.Servers[0], Docker: &DockerStorage{Root: "/var/lib/docker"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if f.Path == "/etc/docker/daemon.json" {
			s := string(f.Content)
			if !strings.Contains(s, `"data-root": "/var/lib/docker"`) || strings.Contains(s, "storage-driver") || !strings.Contains(s, `"live-restore": true`) {
				t.Fatal(s)
			}
		}
	}
}
