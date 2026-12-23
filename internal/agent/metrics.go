package agent

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"
)

// WriteMetrics writes the agent's Prometheus metrics: build info, backup
// results (repository host) and the expiry of every certificate under
// /app/*/config/certs (plan §12: BackupLastSuccessAge, BackupFailed,
// RestoreTestStale, CertExpiresSoon).
func (s *Server) WriteMetrics(w io.Writer, root string, now time.Time) {
	s.writeMetrics(w, root, now, true)
}

// writeMetrics leaves the backups out when they are another cluster's.
func (s *Server) writeMetrics(w io.Writer, root string, now time.Time, backups bool) {
	fmt.Fprintf(w, "# HELP pgforge_agent_info Agent build information.\n# TYPE pgforge_agent_info gauge\npgforge_agent_info{version=%q} 1\n", s.Version)

	if s.Backup != nil && backups {
		st := s.Backup.Status(now)
		// repo="1" holds repo1's backups and the operations that are not
		// per repository; repo="2" the backups on backup.repo2.
		type series struct {
			kind, repo string
			run        *BackupRun
		}
		var all []series
		for _, m := range []struct {
			repo string
			runs map[string]*BackupRun
		}{{"1", st.Last}, {"2", st.Repo2}} {
			kinds := make([]string, 0, len(m.runs))
			for k := range m.runs {
				kinds = append(kinds, k)
			}
			sort.Strings(kinds)
			for _, k := range kinds {
				all = append(all, series{k, m.repo, m.runs[k]})
			}
		}
		fmt.Fprint(w, "# HELP pgforge_backup_last_run_timestamp_seconds Start of the last run per operation and repository.\n# TYPE pgforge_backup_last_run_timestamp_seconds gauge\n")
		for _, x := range all {
			fmt.Fprintf(w, "pgforge_backup_last_run_timestamp_seconds{kind=%q,repo=%q} %d\n", x.kind, x.repo, x.run.Started.Unix())
		}
		fmt.Fprint(w, "# HELP pgforge_backup_last_run_ok 1 if the last run per operation and repository succeeded.\n# TYPE pgforge_backup_last_run_ok gauge\n")
		for _, x := range all {
			ok := 0
			if x.run.OK {
				ok = 1
			}
			fmt.Fprintf(w, "pgforge_backup_last_run_ok{kind=%q,repo=%q} %d\n", x.kind, x.repo, ok)
		}
		fmt.Fprint(w, "# HELP pgforge_backup_last_success_timestamp_seconds End of the last successful run per operation and repository.\n# TYPE pgforge_backup_last_success_timestamp_seconds gauge\n")
		for _, k := range slices.Sorted(maps.Keys(st.Success)) {
			repo, kind, _ := strings.Cut(k, "/")
			fmt.Fprintf(w, "pgforge_backup_last_success_timestamp_seconds{kind=%q,repo=%q} %d\n", kind, repo, st.Success[k].Unix())
		}
		running := 0
		if st.Running != "" || st.RunningRepo2 != "" {
			running = 1
		}
		fmt.Fprintf(w, "# HELP pgforge_backup_running 1 while a pgBackRest operation runs.\n# TYPE pgforge_backup_running gauge\npgforge_backup_running %d\n", running)
		s.Backup.writeArchiveGap(w)
	}
	if s.Logical != nil && backups {
		s.Logical.WriteMetrics(w, now)
	}
	repo := ""
	if s.Backup != nil && backups {
		repo = s.Backup.dir() + "/data/repo"
	}
	writeRepoFS(w, root, repo, statfs)

	if s.Guard != nil {
		s.Guard.WriteMetrics(w)
	}
	if s.Slots != nil {
		s.Slots.WriteMetrics(w, now)
	}
	if s.Watch != nil {
		s.Watch.WriteMetrics(w)
	}
	if s.Chaos != nil {
		s.Chaos.WriteMetrics(w)
	}

	fmt.Fprint(w, "# HELP pgforge_cert_expiry_timestamp_seconds NotAfter of each certificate file.\n# TYPE pgforge_cert_expiry_timestamp_seconds gauge\n")
	var files []string
	for _, pat := range []string{"app/*/config/certs/*.crt", "app/*/config/certs/*.pem"} {
		m, _ := filepath.Glob(filepath.Join(root, pat))
		files = append(files, m...)
	}
	sort.Strings(files)
	for _, f := range files {
		if strings.HasSuffix(f, "/ca.crt") {
			continue // the CA is reported once, below
		}
		if t, ok := certExpiry(f); ok {
			fmt.Fprintf(w, "pgforge_cert_expiry_timestamp_seconds{path=%q} %d\n", "/"+strings.TrimPrefix(strings.TrimPrefix(f, root), "/"), t.Unix())
		}
	}
	if t, ok := certExpiry(filepath.Join(root, "app/pgforge-agent/config/certs/ca.crt")); ok {
		fmt.Fprintf(w, "pgforge_cert_expiry_timestamp_seconds{path=%q} %d\n", "/app/pgforge-agent/config/certs/ca.crt", t.Unix())
	}
}

func certExpiry(path string) (time.Time, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return time.Time{}, false
	}
	for {
		var b *pem.Block
		b, raw = pem.Decode(raw)
		if b == nil {
			return time.Time{}, false
		}
		if b.Type != "CERTIFICATE" {
			continue
		}
		c, err := x509.ParseCertificate(b.Bytes)
		if err != nil {
			return time.Time{}, false
		}
		return c.NotAfter, true
	}
}

// ReloadMonitoring makes VictoriaMetrics, vmalert and Alertmanager re-read
// their configuration (controller host). Containers that are not running are skipped.
func (o *Ops) ReloadMonitoring(ctx context.Context) ([]string, error) {
	var done []string
	for _, c := range []string{"victoriametrics", "vmalert", "alertmanager"} {
		out, err := o.X.Exec(ctx, "docker", "inspect", "-f", "{{.State.Running}}", c)
		if err != nil || strings.TrimSpace(out) != "true" {
			continue
		}
		if err := o.signal(ctx, c, "HUP"); err != nil {
			return done, err
		}
		done = append(done, c)
	}
	return done, nil
}

// writeRepoFS reports the filesystem of each repository directory on this
// host, for the RepoDiskUsage alerts (plan §11.18): repo1 in the directory
// repo1 ("" when there is none to report), MinIO's data (repo2) on its server.
func writeRepoFS(w io.Writer, root, repo1 string, stat func(string) (FSUsage, error)) {
	type row struct {
		repo string
		u    FSUsage
	}
	var rows []row
	for _, d := range []struct{ repo, dir string }{{"1", repo1}, {"2", "/app/minio/data"}} {
		if d.dir == "" {
			continue
		}
		p := filepath.Join(root, d.dir)
		if fi, err := os.Stat(p); err != nil || !fi.IsDir() {
			continue
		}
		if u, err := stat(p); err == nil {
			rows = append(rows, row{d.repo, u})
		}
	}
	if len(rows) == 0 {
		return
	}
	fmt.Fprint(w, "# HELP pgforge_repo_fs_size_bytes Size of the filesystem holding a backup repository.\n# TYPE pgforge_repo_fs_size_bytes gauge\n")
	for _, r := range rows {
		fmt.Fprintf(w, "pgforge_repo_fs_size_bytes{repo=%q} %d\n", r.repo, r.u.SizeBytes)
	}
	fmt.Fprint(w, "# HELP pgforge_repo_fs_avail_bytes Free space for the repository on its filesystem.\n# TYPE pgforge_repo_fs_avail_bytes gauge\n")
	for _, r := range rows {
		fmt.Fprintf(w, "pgforge_repo_fs_avail_bytes{repo=%q} %d\n", r.repo, r.u.AvailBytes)
	}
}
