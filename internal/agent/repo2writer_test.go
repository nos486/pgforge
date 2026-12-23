package agent

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeBucket keeps objects.
type fakeBucket struct {
	mu  sync.Mutex
	obj map[string][]byte
	at  map[string]time.Time
	srv *httptest.Server
}

func newFakeBucket(t *testing.T) *fakeBucket {
	f := &fakeBucket{obj: map[string][]byte{}, at: map[string]time.Time{}}
	f.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if r.Method == http.MethodPut {
			f.obj[r.URL.Path], _ = io.ReadAll(r.Body)
			f.at[r.URL.Path] = time.Now()
			return
		}
		b, ok := f.obj[r.URL.Path]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Last-Modified", f.at[r.URL.Path].UTC().Format(http.TimeFormat))
		_, _ = w.Write(b)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

const writerObject = "/bucket/repo/pgforge-writer/pgf-main.json"

func (f *fakeBucket) writer(t *testing.T) (w Repo2Writer) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := json.Unmarshal(f.obj[writerObject], &w); err != nil {
		t.Fatal(err)
	}
	return w
}

func (f *fakeBucket) backup(t *testing.T, x Executor, onDB bool) *Backup {
	t.Helper()
	u, _ := url.Parse(f.srv.URL)
	root := t.TempDir()
	ca := filepath.Join(root, "app/pgbackrest/config/certs/ca.crt")
	_ = os.MkdirAll(filepath.Dir(ca), 0o755)
	_ = os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: f.srv.Certificate().Raw}), 0o644)
	writeConf(t, root, "[global]\nrepo2-type=s3\nrepo2-s3-endpoint="+u.Hostname()+"\nrepo2-storage-port="+u.Port()+
		"\nrepo2-s3-bucket=bucket\nrepo2-s3-uri-style=path\nrepo2-s3-key=k\nrepo2-s3-key-secret=s\nrepo2-path=/repo\n"+
		"repo2-storage-ca-file=/etc/pgbackrest/certs/ca.crt\n\n[pgf-main]\npg1-path=/x\n")
	return &Backup{X: x, Root: root, onDB: onDB}
}

func shortWriter(t *testing.T) {
	r, st, se := repo2WriterRenew, repo2WriterStale, repo2WriterSettle
	t.Cleanup(func() { repo2WriterRenew, repo2WriterStale, repo2WriterSettle = r, st, se })
	repo2WriterRenew, repo2WriterStale, repo2WriterSettle = 20*time.Millisecond, 3*time.Second, 300*time.Millisecond
}

// repo2Exec answers the questions about unfinished backups.
func repo2Exec(age time.Duration, finished ...string) *fakeExec {
	var l []string
	for _, f := range finished {
		l = append(l, `{"label":"`+f+`"}`)
	}
	m := map[string]string{}
	for _, c := range []string{"pgbackrest pgbackrest", "-u postgres postgres pgbackrest"} {
		m["docker exec "+c+" --repo=2 --output=json repo-ls backup/pgf-main"] = `{"20261223-064836F":{"type":"path"},"backup.info":{"type":"file","time":9999999999}}`
		m["docker exec "+c+" --repo=2 --output=json --recurse repo-ls backup/pgf-main/20261223-064836F"] = fmt.Sprintf(`{"pg_data/base/1.zst":{"type":"file","size":1,"time":%d}}`, time.Now().Add(-age).Unix())
		m["docker exec "+c+" --stanza=pgf-main --output=json --repo=2 info"] = `[{"name":"pgf-main","backup":[` + strings.Join(l, ",") + `]}]`
	}
	return &fakeExec{out: m}
}

func TestOneServerWritesRepo2(t *testing.T) {
	shortWriter(t)
	ctx := context.Background()
	f := newFakeBucket(t)
	x := repo2Exec(2 * time.Hour)
	db, host := f.backup(t, x, true), f.backup(t, x, true)
	host.Instance = ""
	j, err := db.job()
	if err != nil {
		t.Fatal(err)
	}

	release, err := db.claimRepo2(ctx, j, KindFull)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := host.claimRepo2(ctx, j, KindDiff); !errors.Is(err, ErrRepo2InUse) || !strings.Contains(err.Error(), "a full backup by a database server") {
		t.Fatalf("two servers write into repo2: %v", err)
	}
	if w, err := host.repo2Writer(ctx); err != nil || w == nil || w.Kind != KindFull {
		t.Fatalf("%+v %v", w, err)
	}
	if w, err := db.repo2Writer(ctx); err != nil || w != nil {
		t.Fatalf("itself: %+v %v", w, err)
	}
	// It is renewed: longer than the time after which it does not count any more.
	time.Sleep(repo2WriterStale + time.Second)
	if _, err := host.claimRepo2(ctx, j, KindDiff); !errors.Is(err, ErrRepo2InUse) {
		t.Fatalf("not renewed: %v", err)
	}
	release()
	if !f.writer(t).Done {
		t.Fatal("not released")
	}
	release, err = host.claimRepo2(ctx, j, KindDiff)
	if err != nil {
		t.Fatal(err)
	}
	release()

	// Both at the same moment: at most one.
	var wg sync.WaitGroup
	var mu sync.Mutex
	won := 0
	for _, b := range []*Backup{db, host} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r, err := b.claimRepo2(ctx, j, KindFull); err == nil {
				mu.Lock()
				won++
				mu.Unlock()
				time.Sleep(time.Second)
				r()
			}
		}()
	}
	wg.Wait()
	if won != 1 {
		t.Fatalf("%d servers write into repo2", won)
	}
}

// TestUnfinishedBackupInRepo2: the agent that started it does not say anything (any more).
func TestUnfinishedBackupInRepo2(t *testing.T) {
	shortWriter(t)
	f := newFakeBucket(t)
	for _, c := range []struct {
		name string
		x    *fakeExec
		busy bool
	}{
		{"it still grows", repo2Exec(20 * time.Minute), true},
		{"it stands still", repo2Exec(2 * time.Hour), false},
		{"it is finished", repo2Exec(time.Minute, "20261223-064836F"), false},
	} {
		f.mu.Lock()
		clear(f.obj)
		f.mu.Unlock()
		b := f.backup(t, c.x, true)
		j, err := b.job()
		if err != nil {
			t.Fatal(err)
		}
		release, err := b.claimRepo2(context.Background(), j, KindFull)
		if errors.Is(err, ErrRepo2InUse) != c.busy || !c.busy && err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if err == nil {
			release()
		}
	}
	// Storage that does not answer: nobody knows, so nobody writes.
	b := f.backup(t, &fakeExec{}, true)
	j, _ := b.job()
	f.srv.Close()
	if _, err := b.claimRepo2(context.Background(), j, KindFull); err == nil {
		t.Fatal("started without knowing")
	}
}

// TestRestartedAgentKeepsItsMark: the agent restarted while pgBackRest goes on. Its next
// try fails on the lock of pgBackRest, and must not end the mark.
func TestRestartedAgentKeepsItsMark(t *testing.T) {
	shortWriter(t)
	ctx := context.Background()
	f := newFakeBucket(t)
	x := repo2Exec(time.Minute) // files still arrive
	mine, other := f.backup(t, x, true), f.backup(t, x, true)
	j, err := mine.job()
	if err != nil {
		t.Fatal(err)
	}
	r, _ := readRepo2(mine.Root, mine.dir())
	c, _ := r.client()
	if err := r.putWriter(ctx, c, j.Stanza, Repo2Writer{ID: mine.writerID(), Kind: KindFull}); err != nil {
		t.Fatal(err)
	}
	release, err := mine.claimRepo2(ctx, j, KindFull)
	if err != nil {
		t.Fatal(err)
	}
	release()
	time.Sleep(repo2WriterStale + 1100*time.Millisecond)
	if _, err := other.claimRepo2(ctx, j, KindFull); !errors.Is(err, ErrRepo2InUse) {
		t.Fatalf("the other server may write while the first backup runs: %v", err)
	}
}

// TestRepo2InUseIsNoFailure: the backup waits, and the tries do not run out.
func TestRepo2InUseIsNoFailure(t *testing.T) {
	x := &fakeExec{}
	b := newBackupRepo2(t, x)
	b.claim = func(string) (func(), error) { return nil, ErrRepo2InUse }
	if _, err := b.Start(context.Background(), BackupRequest{Kind: KindFull, Repo: 2, Wait: true}, "schedule"); err != nil {
		t.Fatal(err)
	}
	if len(x.lines()) != 0 || b.failures[2][KindFull] != 0 || b.Status(time.Now()).Repo2[KindFull].OK {
		t.Fatal(x.lines(), b.failures)
	}
}
