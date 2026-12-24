package agent

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgfort/internal/render"
)

// Monitor collects what the exporters do not know: the containers that should
// run on this server, the VIP, the firewall, etcd alarms, MinIO and
// PostgreSQL details of every database. It runs on its own clock and /metrics
// only prints the last result, so a hanging Docker or PostgreSQL cannot hold
// up the scrape.
type Monitor struct {
	O    *Ops
	Root string // files root
	Log  *slog.Logger
	// Addrs returns this host's addresses; tests replace it.
	Addrs func() ([]net.Addr, error)

	mu    sync.Mutex
	parts map[string][]byte
	wal   walCounter // used by slow only
}

// Intervals of the two collections.
const (
	monitorFast = 15 * time.Second
	monitorSlow = 2 * time.Minute
)

// Loop collects until ctx ends.
func (m *Monitor) Loop(ctx context.Context) {
	run := func(part string, every time.Duration, f func(context.Context, *promText)) {
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			m.collect(ctx, part, every, f)
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}
	go run("slow", monitorSlow, m.slow)
	run("fast", monitorFast, m.fast)
}

func (m *Monitor) collect(ctx context.Context, part string, limit time.Duration, f func(context.Context, *promText)) {
	ctx, cancel := context.WithTimeout(ctx, limit-limit/10)
	defer cancel()
	var p promText
	f(ctx, &p)
	var b bytes.Buffer
	p.writeTo(&b)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.parts == nil {
		m.parts = map[string][]byte{}
	}
	m.parts[part] = b.Bytes()
}

var repoContainerRE = regexp.MustCompile(`container="(pgbackrest(?:-repo-[^"]+)?)"`)

// WriteMetrics prints the last collection, without the backup repositories
// of other clusters: ownRepo is the container of the asking one, if any.
func (m *Monitor) WriteMetrics(w io.Writer, ownRepo string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, part := range []string{"fast", "slow"} {
		for line := range bytes.Lines(m.parts[part]) {
			if x := repoContainerRE.FindSubmatch(line); x == nil || string(x[1]) == ownRepo {
				_, _ = w.Write(line)
			}
		}
	}
}

// job reads what belongs on this server; nil before the first Apply of a
// controller that writes it.
func (m *Monitor) job() *render.MonitorJob {
	b, err := os.ReadFile(filepath.Join(m.Root, render.MonitorJobPath))
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) && m.Log != nil {
			m.Log.Warn("monitor", "err", err)
		}
		return nil
	}
	var j render.MonitorJob
	if err := json.Unmarshal(b, &j); err != nil {
		if m.Log != nil {
			m.Log.Warn("monitor", "err", err)
		}
		return nil
	}
	return &j
}

func (m *Monitor) fast(ctx context.Context, p *promText) {
	j := m.job()
	if j == nil {
		return
	}
	m.containers(ctx, p, j.Projects)
	m.firewall(ctx, p, j.Firewall)
	if j.VIP != "" {
		m.vip(p, j.VIP)
	}
	if j.Postgres {
		m.postgres(ctx, p)
		m.sessions(ctx, p)
	}
	p.gauge("pgfort_monitor_collected_timestamp_seconds", "When the agent last finished a collection.", float64(time.Now().Unix()), "part", "fast")
}

func (m *Monitor) slow(ctx context.Context, p *promText) {
	j := m.job()
	if j == nil {
		return
	}
	m.logs(p)
	if j.Etcd != "" {
		m.etcdAlarms(ctx, p, j.Etcd)
	}
	if j.MinIO != "" {
		m.minio(ctx, p, j.MinIO)
	}
	if j.Postgres {
		m.databases(ctx, p)
		m.databaseWAL(ctx, p)
		m.clients(ctx, p)
	}
	p.gauge("pgfort_monitor_collected_timestamp_seconds", "When the agent last finished a collection.", float64(time.Now().Unix()), "part", "slow")
}

// inspected is the part of "docker inspect" the monitor reads.
type inspected struct {
	ID           string `json:"Id"`
	Name         string `json:"Name"`
	RestartCount int    `json:"RestartCount"`
	State        struct {
		Status     string    `json:"Status"`
		ExitCode   int       `json:"ExitCode"`
		Running    bool      `json:"Running"`
		Restarting bool      `json:"Restarting"`
		OOMKilled  bool      `json:"OOMKilled"`
		StartedAt  time.Time `json:"StartedAt"`
		Health     *struct {
			Status string `json:"Status"`
		} `json:"Health"`
	} `json:"State"`
	NetworkSettings struct {
		Ports map[string][]struct {
			HostIP   string `json:"HostIp"`
			HostPort string `json:"HostPort"`
		} `json:"Ports"`
	} `json:"NetworkSettings"`
}

var containerNameRE = regexp.MustCompile(`(?m)^\s*container_name:\s*["']?([A-Za-z0-9_.-]+)`)

// expected lists the container names of the projects' compose files. once are
// those that do a job and end (restart: "no"), such as the setup of the
// controller.
func (m *Monitor) expected(projects []string) (out map[string]string, once map[string]bool) {
	out, once = map[string]string{}, map[string]bool{}
	for _, pr := range projects {
		b, err := os.ReadFile(filepath.Join(m.Root, "app", pr, "docker-compose.yml"))
		if err != nil {
			continue
		}
		for _, x := range containerNameRE.FindAllSubmatch(b, -1) {
			out[string(x[1])] = pr
		}
		var f struct {
			Services map[string]struct {
				Name    string `yaml:"container_name"`
				Restart string `yaml:"restart"`
			} `yaml:"services"`
		}
		_ = yaml.Unmarshal(b, &f) // a broken file: every container counts as a service
		for _, s := range f.Services {
			if s.Restart == "no" {
				once[s.Name] = true
			}
		}
	}
	return out, once
}

func (m *Monitor) containers(ctx context.Context, p *promText, projects []string) {
	out, err := m.O.X.Exec(ctx, "docker", "ps", "-aq", "--no-trunc")
	p.gauge("pgfort_docker_up", "1 if the Docker daemon answers.", b2f(err == nil))
	if err != nil {
		return
	}
	var list []inspected
	if ids := strings.Fields(out); len(ids) > 0 {
		// A container that went away meanwhile fails the command, but the
		// others are still printed.
		out, err = m.O.X.Exec(ctx, "docker", append([]string{"inspect", "--type", "container"}, ids...)...)
		if jerr := json.Unmarshal([]byte(out), &list); jerr != nil {
			if m.Log != nil {
				m.Log.Warn("monitor: docker inspect", "err", errors.Join(err, jerr))
			}
			return
		}
	}
	byName := map[string]inspected{}
	for _, c := range list {
		name := strings.TrimPrefix(c.Name, "/")
		byName[name] = c
		// Docker sends the traffic of a published port past the input rules.
		for port, binds := range c.NetworkSettings.Ports {
			for _, b := range binds {
				if ip := net.ParseIP(b.HostIP); ip != nil && ip.IsLoopback() {
					continue
				}
				p.gauge("pgfort_container_published_port", "A container port published to the network, which bypasses the firewall's input rules.", 1,
					"container", name, "port", port, "host_ip", b.HostIP, "host_port", b.HostPort)
			}
		}
	}
	names, once := m.expected(projects)
	for _, name := range slices.Sorted(maps.Keys(names)) {
		c, ok := byName[name]
		if once[name] && (!ok || c.State.Status == "exited" && c.State.ExitCode == 0) {
			continue // it did its job; afterwards "docker container prune" may remove it
		}
		l := []string{"container", name, "project", names[name]}
		p.gauge("pgfort_container_running", "1 if a container that belongs on this server runs.", b2f(ok && c.State.Running && !c.State.Restarting), l...)
		if !ok {
			continue
		}
		if len(c.ID) >= 12 {
			// Loki labels container logs with the id; this gives it a name.
			p.gauge("pgfort_container_info", "The id of a container.", 1, "container", name, "id", c.ID[:12])
		}
		p.counter("pgfort_container_restarts_total", "Times Docker restarted the container since it was created.", float64(c.RestartCount), l...)
		p.gauge("pgfort_container_oom_killed", "1 if the last stop of the container was an out-of-memory kill.", b2f(c.State.OOMKilled), l...)
		if c.State.Health != nil {
			p.gauge("pgfort_container_healthy", "0 while the container's health check fails.", b2f(c.State.Health.Status != "unhealthy"), l...)
		}
		if !c.State.Running {
			continue
		}
		p.gauge("pgfort_container_start_time_seconds", "When the container started.", float64(c.State.StartedAt.Unix()), l...)
		if v, ok := cgroupCPU(c.ID); ok {
			p.counter("pgfort_container_cpu_seconds_total", "CPU time of the container.", v, l...)
		}
		if v, ok := cgroupMemory(c.ID); ok {
			p.gauge("pgfort_container_memory_bytes", "Memory of the container without its inactive page cache.", v, l...)
		}
	}
}

// cgroupFile reads a file of a container's cgroup: v2, or v1 with the
// controller's own tree; systemd or cgroupfs driver.
func cgroupFile(controller, id, file string) (string, bool) {
	for _, base := range []string{"", controller} {
		for _, dir := range []string{"system.slice/docker-" + id + ".scope", "docker/" + id} {
			if b, err := os.ReadFile(filepath.Join(rp("/sys/fs/cgroup"), base, dir, file)); err == nil {
				return string(b), true
			}
		}
	}
	return "", false
}

// cgroupField finds "name value" in a cgroup stat file.
func cgroupField(s, name string) (float64, bool) {
	for _, l := range strings.Split(s, "\n") {
		if k, v, ok := strings.Cut(l, " "); ok && k == name {
			f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
			return f, err == nil
		}
	}
	return 0, false
}

func cgroupCPU(id string) (float64, bool) {
	if s, ok := cgroupFile("", id, "cpu.stat"); ok {
		if v, ok := cgroupField(s, "usage_usec"); ok {
			return v / 1e6, true
		}
	}
	if s, ok := cgroupFile("cpuacct", id, "cpuacct.usage"); ok {
		v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		return v / 1e9, err == nil
	}
	return 0, false
}

func cgroupMemory(id string) (float64, bool) {
	for _, f := range [][2]string{{"memory.current", "inactive_file"}, {"memory.usage_in_bytes", "total_inactive_file"}} {
		s, ok := cgroupFile("memory", id, f[0])
		if !ok {
			continue
		}
		v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			return 0, false
		}
		if st, ok := cgroupFile("memory", id, "memory.stat"); ok {
			if c, ok := cgroupField(st, f[1]); ok && c < v {
				v -= c
			}
		}
		return v, true
	}
	return 0, false
}

// firewall reports whether PgFort's rules are in place.
func (m *Monitor) firewall(ctx context.Context, p *promText, backend string) {
	if backend == "none" {
		return // the server's firewall is not PgFort's business
	}
	loaded := false
	if backend == "firewalld" {
		rules, policy, _ := m.O.firewalldPaths()
		want, err1 := os.ReadFile(rules)
		have, err2 := os.ReadFile(policy)
		out, err3 := m.O.firewalld(ctx, firewalldBus+".policy", "getPolicies")
		loaded = err1 == nil && err2 == nil && bytes.Equal(want, have) &&
			err3 == nil && strings.Contains(out, `string "`+FirewalldPolicyName+`"`)
	} else {
		out, err := m.O.X.Exec(ctx, "nft", "list", "chain", "inet", m.O.NftTable, "input")
		loaded = err == nil && strings.Contains(out, "policy drop")
	}
	p.gauge("pgfort_firewall_loaded", "1 if PgFort's firewall rules are loaded.", b2f(loaded), "backend", backend)
}

// vip reports whether this load balancer holds the virtual IP.
func (m *Monitor) vip(p *promText, vip string) {
	addrs := m.Addrs
	if addrs == nil {
		addrs = net.InterfaceAddrs
	}
	l, err := addrs()
	if err != nil {
		return
	}
	held, want := false, net.ParseIP(vip)
	for _, a := range l {
		if n, ok := a.(*net.IPNet); ok && n.IP.Equal(want) {
			held = true
		}
	}
	p.gauge("pgfort_vip_held", "1 if this load balancer holds the virtual IP.", b2f(held), "vip", vip)
}

// logs reports the size of each service's log directory.
func (m *Monitor) logs(p *promText) {
	dirs, _ := filepath.Glob(filepath.Join(m.Root, "app/*/logs"))
	for _, d := range dirs {
		var n int64
		_ = filepath.WalkDir(d, func(_ string, e fs.DirEntry, err error) error {
			if err == nil && e.Type().IsRegular() {
				if fi, err := e.Info(); err == nil {
					n += fi.Size()
				}
			}
			return nil
		})
		p.gauge("pgfort_log_dir_bytes", "Size of a service's log directory.", float64(n), "service", filepath.Base(filepath.Dir(d)))
	}
}

// etcdAlarms reads the alarms etcd raises (NOSPACE, CORRUPT); its own
// metrics do not carry them.
func (m *Monitor) etcdAlarms(ctx context.Context, p *promText, endpoint string) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	out, err := m.O.X.Exec(ctx, "docker", "exec", "etcd", "etcdctl", "--endpoints="+endpoint,
		"--cacert=/etc/etcd/certs/ca.crt", "--cert=/etc/etcd/certs/server.crt", "--key=/etc/etcd/certs/server.key", "alarm", "list")
	if err != nil {
		return // EtcdMemberDown covers it
	}
	for _, a := range []string{"NOSPACE", "CORRUPT"} {
		p.gauge("pgfort_etcd_alarm", "1 while an etcd alarm is active.", b2f(strings.Contains(out, "alarm:"+a)), "alarm", a)
	}
}

// minio asks the local MinIO for its health.
func (m *Monitor) minio(ctx context.Context, p *promText, addr string) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	up := false
	if ca, err := os.ReadFile(filepath.Join(m.Root, "app/pgfort-agent/config/certs/ca.crt")); err == nil {
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(ca)
		hc := &http.Client{Transport: &http.Transport{DisableKeepAlives: true, TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}}
		if req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr+"/minio/health/live", nil); err == nil {
			if resp, err := hc.Do(req); err == nil {
				resp.Body.Close()
				up = resp.StatusCode == http.StatusOK
			}
		}
	}
	p.gauge("pgfort_minio_up", "1 if MinIO (backup repository 2) answers its health check.", b2f(up))
}
