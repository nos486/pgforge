package agent

import (
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// newBackupRepo2 is newBackup with backup.repo2 (MinIO) configured.
func newBackupRepo2(t *testing.T, x *fakeExec) *Backup {
	t.Helper()
	b := newBackup(t, x)
	b.claim = func(string) (func(), error) { return func() {}, nil }
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c.Servers = append(c.Servers, spec.Server{Name: "minio", IP: "10.10.0.7", Roles: []spec.Role{spec.RoleMinIO}})
	c.Backup.Repo2 = spec.Repo2{Type: spec.Repo2MinIO}
	c.ApplyDefaults()
	job, err := render.BackupJob(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(b.Root, render.BackupJobPath), job, 0o600); err != nil {
		t.Fatal(err)
	}
	return b
}

func TestBackupBothRepositories(t *testing.T) {
	x := &fakeExec{fail: map[string]error{"docker exec pgbackrest pgbackrest --stanza=pgf-main --repo=1 --type=full": os.ErrDeadlineExceeded}}
	b := newBackupRepo2(t, x)
	ctx := context.Background()
	run, err := b.Start(ctx, BackupRequest{Kind: KindFull, Wait: true}, "controller")
	if err != nil {
		t.Fatal(err)
	}
	l := x.lines()
	if len(l) != 2 || l[0] != "docker exec pgbackrest pgbackrest --stanza=pgf-main --repo=1 --type=full --archive-timeout=900 backup" ||
		l[1] != "docker exec pgbackrest pgbackrest --stanza=pgf-main --repo=2 --type=full --archive-timeout=900 backup" {
		t.Fatalf("repo2 must run after repo1, even when repo1 failed: %v", l)
	}
	if run.OK {
		t.Fatalf("returned run is repo1's: %+v", run)
	}
	st := b.Status(time.Now())
	if st.Last[KindFull].OK || st.Repo2[KindFull] == nil || !st.Repo2[KindFull].OK || st.Running != "" {
		t.Fatalf("%+v", st)
	}

	// One repository only.
	x.calls = nil
	if _, err := b.Start(ctx, BackupRequest{Kind: KindDiff, Repo: 2, Wait: true}, "controller"); err != nil {
		t.Fatal(err)
	}
	if l := x.lines(); len(l) != 1 || !strings.Contains(l[0], "--repo=2 --type=diff --archive-timeout=900 backup") {
		t.Fatal(l)
	}
	// stanza-create and check cover every repository; the restore test reads repo1.
	x.calls = nil
	if _, err := b.Start(ctx, BackupRequest{Kind: KindCheck, Wait: true}, "controller"); err != nil {
		t.Fatal(err)
	}
	if l := x.lines(); len(l) != 1 || strings.Contains(l[0], "--repo") {
		t.Fatal(l)
	}
	for _, bad := range []BackupRequest{{Kind: KindCheck, Repo: 2}, {Kind: KindFull, Repo: 3}} {
		if _, err := b.Start(ctx, bad, "controller"); err == nil {
			t.Errorf("%+v accepted", bad)
		}
	}
	// Metrics carry the repository.
	var sb strings.Builder
	(&Server{Backup: b}).WriteMetrics(&sb, t.TempDir(), time.Now())
	for _, want := range []string{`pgforge_backup_last_run_ok{kind="full",repo="1"} 0`, `pgforge_backup_last_run_ok{kind="full",repo="2"} 1`} {
		if !strings.Contains(sb.String(), want) {
			t.Errorf("metrics lack %s", want)
		}
	}
}

// slowExec holds every backup on repo2 until it is released.
type slowExec struct {
	*fakeExec
	started, release chan struct{}
}

func (s slowExec) Exec(ctx context.Context, name string, args ...string) (string, error) {
	out, err := s.fakeExec.Exec(ctx, name, args...)
	if l := strings.Join(args, " "); strings.Contains(l, "--repo=2") && strings.HasSuffix(l, " backup") {
		s.started <- struct{}{}
		<-s.release
	}
	return out, err
}

func TestSlowRepo2DoesNotStopRepo1(t *testing.T) {
	x := slowExec{&fakeExec{}, make(chan struct{}), make(chan struct{})}
	b := newBackupRepo2(t, x.fakeExec)
	b.X = x
	ctx := context.Background()
	if _, err := b.Start(ctx, BackupRequest{Kind: KindFull}, "schedule"); err != nil {
		t.Fatal(err)
	}
	<-x.started // repo1 is done, repo2 takes long
	if st := b.Status(time.Now()); st.Running != "" || st.RunningRepo2 != KindFull {
		t.Fatalf("%+v", st)
	}
	x.calls = nil
	if run, err := b.Start(ctx, BackupRequest{Kind: KindDiff, Wait: true}, "schedule"); err != nil || !run.OK {
		t.Fatalf("%+v %v", run, err)
	}
	if l := x.lines(); len(l) != 1 || !strings.Contains(l[0], "--repo=1 --type=diff") {
		t.Fatal(l)
	}
	for _, r := range []BackupRequest{{Kind: KindIncr, Repo: 2}, {Kind: KindStanzaUpgrade}} {
		if _, err := b.Start(ctx, r, "controller"); !errors.Is(err, ErrBusy) {
			t.Fatalf("%+v: %v", r, err)
		}
	}
	close(x.release)
	for b.Status(time.Now()).RunningRepo2 != "" {
		time.Sleep(time.Millisecond)
	}
	go func() { <-x.started }()
	if _, err := b.Start(ctx, BackupRequest{Kind: KindIncr, Wait: true}, "schedule"); err != nil {
		t.Fatal(err)
	}
	if st := b.Status(time.Now()); st.Running != "" || st.RunningRepo2 != "" || !st.Repo2[KindFull].OK || !st.Repo2[KindIncr].OK || st.Repo2[KindDiff] != nil {
		t.Fatalf("%+v", st)
	}
}

func TestBackupWithoutRepo2(t *testing.T) {
	x := &fakeExec{}
	b := newBackup(t, x)
	if _, err := b.Start(context.Background(), BackupRequest{Kind: KindFull, Repo: 2}, "controller"); err != ErrNoRepo2 {
		t.Fatalf("got %v", err)
	}
	if _, err := b.Start(context.Background(), BackupRequest{Kind: KindRepo2Init}, "controller"); err != ErrNoRepo2 {
		t.Fatalf("got %v", err)
	}
	// Without repo2 nothing changes: no --repo option.
	if _, err := b.Start(context.Background(), BackupRequest{Kind: KindFull, Wait: true}, "controller"); err != nil {
		t.Fatal(err)
	}
	if l := x.lines(); len(l) != 1 || strings.Contains(l[0], "--repo") {
		t.Fatal(l)
	}
}

// TestSignS3 checks the signature against the AWS SigV4 example
// "GET Bucket Lifecycle" (S3 API reference, signature calculation examples).
func TestSignS3(t *testing.T) {
	req, _ := http.NewRequest(http.MethodGet, "https://examplebucket.s3.amazonaws.com/?lifecycle=", nil)
	now, _ := time.Parse("20060102T150405Z", "20130524T000000Z")
	signS3(req, nil, "us-east-1", "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", now)
	want := "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, " +
		"SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"
	if got := req.Header.Get("Authorization"); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

func writeConf(t *testing.T, root, body string) {
	t.Helper()
	p := filepath.Join(root, "app/pgbackrest", pgbackrestConfPath)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestEnsureBucket(t *testing.T) {
	var mu sync.Mutex
	exists := false
	var auth []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		auth = append(auth, r.Method+" "+r.URL.Path+" "+r.Header.Get("Authorization"))
		switch {
		case r.URL.Path != "/pgbackrest":
			w.WriteHeader(http.StatusBadRequest)
		case r.Method == http.MethodHead && exists:
		case r.Method == http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPut:
			exists = true
		}
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	host, port := u.Hostname(), u.Port()
	root := t.TempDir()
	ca := filepath.Join(root, "app/pgbackrest/config/certs/ca.crt")
	_ = os.MkdirAll(filepath.Dir(ca), 0o755)
	_ = os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o644)
	writeConf(t, root, "[global]\nrepo1-path=/x\nrepo2-type=s3\nrepo2-s3-endpoint="+host+"\nrepo2-storage-port="+port+
		"\nrepo2-s3-bucket=pgbackrest\nrepo2-s3-region=us-east-1\nrepo2-s3-uri-style=path\nrepo2-s3-key=k\nrepo2-s3-key-secret=s\n"+
		"repo2-storage-ca-file=/etc/pgbackrest/certs/ca.crt\n\n[pgf-main]\nrepo2-type=ignored\n")
	r, err := readRepo2(root, "/app/pgbackrest")
	if err != nil {
		t.Fatal(err)
	}
	if p, _ := strconv.Atoi(port); r.Port != p || r.CAFile != ca || r.URIStyle != "path" {
		t.Fatalf("%+v", r)
	}
	out, err := r.EnsureBucket(context.Background(), time.Second)
	if err != nil || !strings.HasSuffix(out, "created") {
		t.Fatalf("%q %v", out, err)
	}
	out, err = r.EnsureBucket(context.Background(), time.Second)
	if err != nil || !strings.HasSuffix(out, "exists") {
		t.Fatalf("%q %v", out, err)
	}
	for _, a := range auth {
		if !strings.Contains(a, "Credential=k/") {
			t.Errorf("unsigned request: %s", a)
		}
	}
	// No repo2 in the configuration.
	writeConf(t, root, "[global]\nrepo1-path=/x\n")
	if _, err := readRepo2(root, "/app/pgbackrest"); err != ErrNoRepo2 {
		t.Fatalf("got %v", err)
	}
}

func TestParseRepoLs(t *testing.T) {
	raw := `{".":{"type":"path"},"00000002.history":{"type":"file","size":40,"time":1766300000},
	"0000000100000000":{"type":"path"},
	"0000000100000000/000000010000000000000001-0123456789abcdef0123456789abcdef01234567.zst":{"type":"file","size":10,"time":1766300100},
	"0000000100000000/000000010000000000000002-0123456789abcdef0123456789abcdef01234567.zst":{"type":"file","size":10,"time":1766300200},
	"0000000100000000/000000010000000000000002.00000028.backup":{"type":"file","size":1,"time":1766300200}}`
	segs, tls, err := (&remoteWAL{}).list(time.Now(), func(string) (map[string]repoLsEntry, error) { return parseRepoLs(raw) })
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) != 2 || segs[0].index != 1 || segs[1].index != 2 || segs[1].mtime.Unix() != 1766300200 || len(tls) != 1 || tls[0].tl != "00000002" || tls[0].mtime.Unix() != 1766300000 {
		t.Fatalf("%+v %v", segs, tls)
	}
	if _, err := parseRepoLs("not json"); err == nil {
		t.Fatal("bad JSON accepted")
	}
}

func TestRemoteWALAsksForNewDirectoriesOnly(t *testing.T) {
	now := time.Unix(1766300000, 0)
	repo := map[string]map[string]repoLsEntry{}
	put := func(dir string, seg int, at time.Time) {
		if repo[dir] == nil {
			repo[dir] = map[string]repoLsEntry{}
		}
		repo[dir][fmt.Sprintf("%s%08X-0123456789abcdef0123456789abcdef01234567.zst", dir, seg)] = repoLsEntry{Type: "file", Size: 10, Time: at.Unix()}
	}
	var asked []string
	ask := func(dir string) (map[string]repoLsEntry, error) {
		asked = append(asked, dir)
		if dir != "" && dir != "*" {
			return repo[dir], nil
		}
		out := map[string]repoLsEntry{"00000002.history": {Type: "file", Time: now.Unix()}}
		for d, files := range repo {
			out[d] = repoLsEntry{Type: "path"}
			for n, e := range files {
				if dir == "*" {
					out[d+"/"+n] = e
				}
			}
		}
		return out, nil
	}
	old, before, last := "0000000100000001", "0000000100000002", "0000000100000003"
	put(old, 1, now.Add(-5*time.Hour))
	put(before, 1, now.Add(-10*time.Minute))
	put(last, 1, now)
	c := &remoteWAL{}
	check := func(at time.Time, segs int, want ...string) {
		t.Helper()
		asked = nil
		l, tls, err := c.list(at, ask)
		slices.Sort(asked)
		if err != nil || len(l) != segs || len(tls) != 1 || !slices.Equal(asked, want) {
			t.Fatalf("%d segments, asked %v, want %v; %v", len(l), asked, want, err)
		}
	}
	check(now, 3, "*")
	put(before, 2, now) // out of order
	put(last, 2, now)
	check(now.Add(time.Minute), 5, "", before, last)
	put("0000000100000004", 0, now.Add(2*time.Hour))
	check(now.Add(2*time.Hour), 6, "", before, last, "0000000100000004")
	delete(repo, old) // expired
	check(now.Add(150*time.Minute), 5, "", "0000000100000004")
	check(now.Add(25*time.Hour), 5, "*")
	for i := range 20 { // the agent was off for long
		put(fmt.Sprintf("00000001000001%02X", i), 1, now)
	}
	check(now.Add(26*time.Hour), 25, "", "*")
}

func TestPITRCheckRepo2(t *testing.T) {
	x := &fakeExec{out: map[string]string{
		"docker exec pgbackrest pgbackrest --stanza=pgf-main --output=json --repo=2 info": `[{"name":"pgf-main","archive":[],"backup":[]}]`,
	}}
	p := &PITR{B: newBackupRepo2(t, x)}
	chk, err := p.Check(context.Background(), PITRTarget{Type: TargetLatest, Repo: 2}, time.Now())
	if err != nil || chk.OK {
		t.Fatalf("%+v %v", chk, err)
	}
	// Without a repo the pre-check reads repo1 only, never both mixed.
	x.calls = nil
	_, _ = p.Check(context.Background(), PITRTarget{Type: TargetLatest}, time.Now())
	if l := x.lines(); len(l) != 1 || !strings.Contains(l[0], "--repo=1 info") {
		t.Fatal(l)
	}
	if got := (PITRTarget{Type: TargetLatest, Repo: 2}).restoreArgs("20261221-010000F"); got[0] != "--repo=2" {
		t.Fatal(got)
	}
	if _, err := (PITRTarget{Type: TargetLatest, Repo: 3}).Validate(); err == nil {
		t.Fatal("repo 3 accepted")
	}
	if s := (PITRTarget{Type: TargetLatest, Repo: 2}).String(); s != "end of the archived WAL from repo2" {
		t.Fatal(s)
	}
}

func TestRepoFSMetrics(t *testing.T) {
	root := t.TempDir()
	_ = os.MkdirAll(filepath.Join(root, "app/minio/data"), 0o755)
	var sb strings.Builder
	writeRepoFS(&sb, root, "/app/pgbackrest/data/repo", func(string) (FSUsage, error) { return FSUsage{SizeBytes: 100, AvailBytes: 20}, nil })
	if !strings.Contains(sb.String(), `pgforge_repo_fs_avail_bytes{repo="2"} 20`) || strings.Contains(sb.String(), `repo="1"`) {
		t.Fatal(sb.String())
	}
}
