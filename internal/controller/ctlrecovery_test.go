package controller

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/ctlbackup"
	"github.com/nos486/pgforge/internal/ctlha"
	"github.com/nos486/pgforge/internal/store"
)

// The whole way: key and first backup on one controller, restore on another.
func TestRecoveryKeyAndRestore(t *testing.T) {
	cf, err := compat.Load("../../compat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	type ctl struct {
		s       *Server
		url     string
		dir     string
		restart chan struct{}
	}
	start := func() ctl {
		dir := t.TempDir()
		st, err := store.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		c := ctl{dir: dir, restart: make(chan struct{}, 1)}
		log := slog.New(slog.NewTextHandler(io.Discard, nil))
		c.s = &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: log, Restart: func() { c.restart <- struct{}{} }}
		c.s.CtlBackup = &ctlbackup.Scheduler{Store: st, DataDir: dir, Dir: t.TempDir(), KeyFile: filepath.Join(dir, "recovery.pub"), At: "02:30", Keep: 3, Log: log}
		ts := httptest.NewServer(c.s.Handler())
		t.Cleanup(ts.Close)
		c.url = ts.URL + "/api/v1/controller/"
		return c
	}
	why := map[string]string{"X-PGForge-Reason": "test"}
	a := start()
	spec, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", strings.TrimSuffix(a.url, "controller/")+"clusters/main", spec, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	if resp, _ := req(t, "POST", a.url+"backups", nil, why); resp.StatusCode != 409 {
		t.Fatalf("a backup without a key: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", a.url+"recovery-key", nil, nil); resp.StatusCode != 400 {
		t.Fatalf("no reason: %d", resp.StatusCode)
	}
	resp, out := req(t, "POST", a.url+"recovery-key", nil, why)
	if resp.StatusCode != 200 || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	key, fp := out["key"].(string), out["fingerprint"].(string)
	if _, out := req(t, "GET", a.url+"backups", nil, nil); out["configured"] != false {
		t.Fatal("a key counts before the person has stored it")
	}
	if resp, _ := req(t, "POST", a.url+"recovery-key", []byte(`{"confirm":"0000000000000000"}`), why); resp.StatusCode != 409 {
		t.Fatalf("another key confirmed: %d", resp.StatusCode)
	}
	if resp, out := req(t, "POST", a.url+"recovery-key", []byte(`{"confirm":"`+fp+`"}`), why); resp.StatusCode != 200 {
		t.Fatalf("confirm: %d %v", resp.StatusCode, out)
	}
	if resp, out := req(t, "POST", a.url+"recovery-key", nil, why); resp.StatusCode != 409 || out["key"] != nil {
		t.Fatalf("a second key: %d %v", resp.StatusCode, out)
	}
	_ = filepath.WalkDir(a.dir, func(p string, d os.DirEntry, _ error) error {
		if !d.IsDir() {
			if b, _ := os.ReadFile(p); bytes.Contains(b, []byte(strings.TrimSpace(key))) {
				t.Errorf("%s holds the private recovery key", p)
			}
		}
		return nil
	})
	var name string
	for range 100 { // the first backup starts by itself
		_, out = req(t, "GET", a.url+"backups", nil, nil)
		if l := out["files"].([]any); len(l) > 0 && out["last"] != nil {
			name = l[0].(map[string]any)["name"].(string)
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if name == "" || out["configured"] != true {
		t.Fatalf("no first backup: %v", out)
	}
	get := func(name string) (int, []byte) {
		r, _ := http.NewRequest("GET", a.url+"backups/"+name, nil)
		r.Header.Set("Authorization", "Bearer t0ken")
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, b
	}
	code, archive := get(name)
	if code != 200 || !bytes.HasPrefix(archive, []byte("PGFBAK1\n")) {
		t.Fatalf("download: %d", code)
	}
	if code, _ := get("..%2F..%2Fmaster.key"); code != 404 {
		t.Fatalf("a path outside: %d", code)
	}

	upload := func(c ctl, key string) (*http.Response, map[string]any) {
		var b bytes.Buffer
		m := multipart.NewWriter(&b)
		f, _ := m.CreateFormFile("archive", name)
		f.Write(archive)
		m.WriteField("key", key)
		m.Close()
		return req(t, "POST", c.url+"restore", b.Bytes(), map[string]string{"Content-Type": m.FormDataContentType(), "X-PGForge-Reason": "lost"})
	}
	if resp, _ := upload(a, key); resp.StatusCode != 409 {
		t.Fatalf("restore over clusters: %d", resp.StatusCode)
	}
	b := start()
	other, _ := ctlbackup.GenerateRecoveryKey()
	wrong, _ := other.MarshalPrivate()
	for _, k := range []string{"", "nonsense", string(wrong), string(other.MarshalPublic())} {
		if resp, out := upload(b, k); resp.StatusCode/100 != 4 {
			t.Fatalf("key %q: %d %v", k, resp.StatusCode, out)
		}
	}
	resp, out = upload(b, key)
	if resp.StatusCode != 200 || len(out["clusters"].([]any)) != 1 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	select {
	case <-b.restart:
	case <-time.After(5 * time.Second):
		t.Fatal("no restart")
	}
	b.s.Store.Close()
	if aside, err := ctlbackup.FinishRestore(b.dir, time.Now()); err != nil || aside == "" {
		t.Fatal(aside, err)
	}
	st, err := store.Open(b.dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if c, err := st.GetCluster(context.Background(), "main"); err != nil || c.Version != 1 {
		t.Fatal(c, err)
	}
	if r, _ := ctlha.LoadRole(b.dir); r.Epoch != 2 || r.Role != ctlha.RoleActive {
		t.Fatalf("%+v: the agents must follow the restored controller, not the old one", r)
	}
}
