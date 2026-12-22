package registry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func TestGatewayAndCatalog(t *testing.T) {
	mem := NewMemory()
	back := httptest.NewServer(mem)
	defer back.Close()
	u, _ := url.Parse(back.URL)
	readOnly := false
	audit := make(chan string, 100)
	g := &Gateway{Backend: u,
		Authorize: func(r *http.Request) (string, Access) {
			user, pass, ok := r.BasicAuth()
			switch {
			case ok && pass == "push":
				return user, PushAccess
			case ok && pass == "pull":
				return user, PullAccess
			}
			return "", NoAccess
		},
		ReadOnly: func() bool { return readOnly },
		Audit:    func(who, action, target, _ string) { audit <- who + " " + action + " " + target },
	}
	gw := httptest.NewServer(g)
	defer gw.Close()
	ctx := context.Background()
	pusher := &Client{Base: gw.URL, Username: "ci", Password: "push"}
	puller := &Client{Base: gw.URL, Username: "app", Password: "pull"}
	anon := &Client{Base: gw.URL}

	dir := t.TempDir()
	a, err := OpenArchive(saveArchive(t, dir, "tools:1.0", "one"), dir)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := puller.Push(ctx, a, "", "unverified/tools", "1.0"); err == nil {
		t.Fatal("a pull identity pushed")
	}
	if _, err := anon.Repositories(ctx); err == nil {
		t.Fatal("anonymous read")
	}
	p, err := pusher.Push(ctx, a, "", "unverified/tools", "1.0")
	if err != nil {
		t.Fatal(err)
	}
	// The gateway writes the entry after it has answered, so wait for it.
	for want, seen := "ci registry.push unverified/tools:1.0", []string{}; ; {
		select {
		case e := <-audit:
			seen = append(seen, e)
		case <-time.After(5 * time.Second):
			t.Fatalf("audit: %v", seen)
		}
		if seen[len(seen)-1] == want {
			break
		}
	}
	list, err := puller.List(ctx)
	if err != nil || len(list) != 1 || list[0].Trusted || list[0].Digest != p.Digest || list[0].Arch != "amd64" {
		t.Fatalf("list: %+v %v", list, err)
	}
	// Trust = copy out of the unverified namespace; the digest is unchanged.
	d, err := pusher.Copy(ctx, "unverified/tools", "1.0", "tools", "1.0")
	if err != nil || d != p.Digest {
		t.Fatalf("copy: %s %v", d, err)
	}
	im, err := puller.Inspect(ctx, "tools", "1.0")
	if err != nil || !im.Trusted || im.Digest != p.Digest {
		t.Fatalf("inspect: %+v %v", im, err)
	}
	readOnly = true
	if _, err := pusher.Delete(ctx, "unverified/tools", "1.0"); err == nil {
		t.Fatal("a delete during garbage collection")
	}
	readOnly = false
	if _, err := pusher.Delete(ctx, "unverified/tools", "1.0"); err != nil {
		t.Fatal(err)
	}
	if tags, _ := puller.Tags(ctx, "unverified/tools"); len(tags) != 0 {
		t.Fatalf("tags after delete: %v", tags)
	}
}
