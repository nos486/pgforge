package agent

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// WriteMetrics writes the agent's Prometheus metrics: build info, backup
// results (repository host) and the expiry of every certificate under
// /app/*/config/certs (plan §12: BackupLastSuccessAge, BackupFailed,
// RestoreTestStale, CertExpiresSoon).
func (s *Server) WriteMetrics(w io.Writer, root string, now time.Time) {
	fmt.Fprintf(w, "# HELP pgforge_agent_info Agent build information.\n# TYPE pgforge_agent_info gauge\npgforge_agent_info{version=%q} 1\n", s.Version)

	if s.Backup != nil {
		st := s.Backup.Status(now)
		kinds := make([]string, 0, len(st.Last))
		for k := range st.Last {
			kinds = append(kinds, k)
		}
		sort.Strings(kinds)
		fmt.Fprint(w, "# HELP pgforge_backup_last_run_timestamp_seconds Start of the last run per operation.\n# TYPE pgforge_backup_last_run_timestamp_seconds gauge\n")
		for _, k := range kinds {
			fmt.Fprintf(w, "pgforge_backup_last_run_timestamp_seconds{kind=%q} %d\n", k, st.Last[k].Started.Unix())
		}
		fmt.Fprint(w, "# HELP pgforge_backup_last_run_ok 1 if the last run per operation succeeded.\n# TYPE pgforge_backup_last_run_ok gauge\n")
		for _, k := range kinds {
			ok := 0
			if st.Last[k].OK {
				ok = 1
			}
			fmt.Fprintf(w, "pgforge_backup_last_run_ok{kind=%q} %d\n", k, ok)
		}
		fmt.Fprint(w, "# HELP pgforge_backup_last_success_timestamp_seconds End of the last successful run per operation.\n# TYPE pgforge_backup_last_success_timestamp_seconds gauge\n")
		for _, k := range kinds {
			if r := st.Last[k]; r.OK && r.Finished != nil {
				fmt.Fprintf(w, "pgforge_backup_last_success_timestamp_seconds{kind=%q} %d\n", k, r.Finished.Unix())
			}
		}
		running := 0
		if st.Running != "" {
			running = 1
		}
		fmt.Fprintf(w, "# HELP pgforge_backup_running 1 while a pgBackRest operation runs.\n# TYPE pgforge_backup_running gauge\npgforge_backup_running %d\n", running)
	}

	if s.Guard != nil {
		s.Guard.WriteMetrics(w)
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
		if _, err := o.X.Exec(ctx, "docker", "kill", "-s", "HUP", c); err != nil {
			return done, err
		}
		done = append(done, c)
	}
	return done, nil
}
