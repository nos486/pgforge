package doctor

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/spec"
)

// fake is an in-memory Host.
type fake struct {
	files map[string]string
	dirs  map[string][]string
	bins  map[string]bool
	cmds  map[string]string // "name arg..." -> stdout; missing = error
}

type fi struct {
	name string
	dir  bool
}

func (f fi) Name() string       { return f.name }
func (f fi) Size() int64        { return 0 }
func (f fi) Mode() fs.FileMode  { return 0o755 | map[bool]fs.FileMode{true: fs.ModeDir}[f.dir] }
func (f fi) ModTime() time.Time { return time.Time{} }
func (f fi) IsDir() bool        { return f.dir }
func (f fi) Sys() any           { return nil }

func (h *fake) ReadFile(p string) ([]byte, error) {
	if s, ok := h.files[p]; ok {
		return []byte(s), nil
	}
	return nil, os.ErrNotExist
}
func (h *fake) Stat(p string) (fs.FileInfo, error) {
	if _, ok := h.files[p]; ok {
		return fi{p, false}, nil
	}
	if _, ok := h.dirs[p]; ok {
		return fi{p, true}, nil
	}
	return nil, os.ErrNotExist
}
func (h *fake) ReadDir(p string) ([]fs.DirEntry, error) {
	names, ok := h.dirs[p]
	if !ok {
		return nil, os.ErrNotExist
	}
	var out []fs.DirEntry
	for _, n := range names {
		out = append(out, fs.FileInfoToDirEntry(fi{n, true}))
	}
	return out, nil
}
func (h *fake) LookPath(n string) bool { return h.bins[n] }
func (h *fake) Run(_ context.Context, name string, args ...string) (string, error) {
	if out, ok := h.cmds[strings.Join(append([]string{name}, args...), " ")]; ok {
		return out, nil
	}
	return "", errors.New("exit 1")
}

func rhel9DB() *fake {
	return &fake{
		files: map[string]string{
			"/etc/os-release":                             "ID=\"rhel\"\nVERSION_ID=\"9.4\"\nPRETTY_NAME=\"Red Hat Enterprise Linux 9.4\"\n",
			"/etc/hostname":                               "pg-node1\n",
			"/proc/sys/kernel/osrelease":                  "5.14.0-427.el9.x86_64\n",
			"/proc/cpuinfo":                               strings.Repeat("processor\t: 0\n", 8),
			"/proc/meminfo":                               "MemTotal:       33554432 kB\nSwapTotal:       4194304 kB\n",
			"/sys/fs/cgroup/cgroup.controllers":           "cpu memory",
			"/sys/fs/selinux/enforce":                     "1",
			"/sys/kernel/mm/transparent_hugepage/enabled": "always madvise [never]",
			"/dev/watchdog":                               "",
			"/etc/passwd":                                 "root:x:0:0::/root:/bin/bash\npostgres:x:999:999::/var/lib/postgresql:/sbin/nologin\n",
			"/proc/net/tcp":                               "  sl  local_address rem_address   st\n   0: 00000000:0016 00000000:0000 0A\n",
		},
		dirs: map[string][]string{"/sys/module/overlay": nil, "/sys/module/br_netfilter": nil, "/sys/module/softdog": nil, "/app": {"docker"}},
		bins: map[string]bool{"docker": true, "chronyd": true, "tar": true, "zstd": true, "ip": true, "mkfs.xfs": true, "lvs": true, "tuned-adm": true, "nft": true},
		cmds: map[string]string{
			"docker version --format {{.Server.Version}}": "29.1.3\n",
			"docker compose version":                      "Docker Compose version v2.40.0\n",
			"rpm -q container-selinux":                    "container-selinux-2.235",
			"rpm -q policycoreutils-python-utils":         "policycoreutils-python-utils-3.6",
			"xfs_info /app":                               "meta-data=/dev/mapper/app ... naming =version 2 bsize=4096 ascii-ci=0, ftype=1",
		},
	}
}

func opts(t *testing.T) Options {
	cf, err := compat.Load("../../compat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return Options{Roles: []spec.Role{spec.RoleDB, spec.RoleEtcd}, Compat: cf, PGMaj: 18, Ports: []int{5432, 6432, 8008, 2379, 2380}}
}

func status(r Report, id string) Status {
	for _, c := range r.Checks {
		if c.ID == id {
			return c.Status
		}
	}
	return "missing"
}

func TestHealthyRHEL9(t *testing.T) {
	r := Run(context.Background(), rhel9DB(), opts(t))
	for _, c := range r.Checks {
		if c.Required && c.Status == Fail {
			t.Errorf("unexpected fail %s: %s", c.ID, c.Detail)
		}
	}
	if !r.Ready || r.OS.EL != "el9" || r.CPUs != 8 || r.MemMB != 32768 {
		t.Fatalf("report %+v", r)
	}
	if s := Script(r, ""); strings.Contains(s, "dnf install") {
		t.Fatalf("healthy host must not install anything:\n%s", s)
	}
}

func TestOldRHELAndMissingDocker(t *testing.T) {
	h := rhel9DB()
	h.files["/etc/os-release"] = "ID=\"rhel\"\nVERSION_ID=\"8.1\"\nPRETTY_NAME=\"Red Hat Enterprise Linux 8.1\"\n"
	h.files["/proc/sys/kernel/osrelease"] = "4.18.0-147.el8.x86_64"
	delete(h.bins, "docker")
	delete(h.bins, "zstd")
	delete(h.dirs, "/sys/module/softdog")
	h.cmds["rpm -q podman"] = "podman-4.0"
	h.files["/proc/net/tcp"] += "   1: 00000000:1538 00000000:0000 0A\n" // 5432 busy
	h.files["/etc/passwd"] += "systemd-coredump:x:1001:1001::/:/sbin/nologin\n"

	r := Run(context.Background(), h, opts(t))
	if r.Ready {
		t.Fatal("must not be ready")
	}
	for id, want := range map[string]Status{
		"os.version": Fail, "docker.engine": Fail, "tools": Fail, "kernel.modules": Fail,
		"docker.conflicts": Fail, "conflict.ports": Fail, "conflict.uid": Warn, "os.kernel": Pass,
	} {
		if got := status(r, id); got != want {
			t.Errorf("%s = %s, want %s", id, got, want)
		}
	}
	s := Script(r, "/mnt/bundle")
	for _, want := range []string{"--enablerepo=pgforge-el8", "docker-ce", "zstd", "modprobe -a softdog", "# dnf remove -y podman", "systemctl enable --now docker", "needs manual action"} {
		if !strings.Contains(s, want) {
			t.Errorf("script missing %q:\n%s", want, s)
		}
	}
}

// The skew is the difference of the two clocks, not the time the check takes.
func TestSkewIgnoresSlowConnection(t *testing.T) {
	h, o := rhel9DB(), opts(t)
	h.cmds["date +%s.%N"] = "1005.000000000\n"
	n := 0
	o.Clock = func() time.Time { n++; return time.Unix(990+int64(n)*10, 0) } // 1000 before, 1010 after
	if got := status(Run(context.Background(), h, o), "time.skew"); got != Pass {
		t.Fatalf("time.skew = %s", got)
	}
}

// A server that already runs PGForge can be bootstrapped again.
func TestManagedServerPorts(t *testing.T) {
	h := rhel9DB()
	h.files["/proc/net/tcp"] += "   1: 00000000:1538 00000000:0000 0A\n"
	h.files["/app/pgforge-agent/docker-compose.yml"] = "name: pgforge-agent"
	if got := status(Run(context.Background(), h, opts(t)), "conflict.ports"); got != Warn {
		t.Fatalf("conflict.ports = %s", got)
	}
}

func TestUbuntuLBSmall(t *testing.T) {
	h := rhel9DB()
	h.files["/etc/os-release"] = "ID=ubuntu\nVERSION_ID=\"24.04\"\nPRETTY_NAME=\"Ubuntu 24.04 LTS\"\n"
	h.files["/proc/meminfo"] = "MemTotal: 1048576 kB\nSwapTotal: 0 kB\n"
	delete(h.files, "/sys/fs/selinux/enforce")
	h.cmds["dpkg-query -W -f=${Status} docker.io"] = "install ok installed"
	o := opts(t)
	o.Roles = []spec.Role{spec.RoleLB}
	o.Clock = func() time.Time { return time.Unix(1002, 0) }
	h.cmds["date +%s.%N"] = "1000.000000000\n"
	r := Run(context.Background(), h, o)
	for id, want := range map[string]Status{"res.cpu_ram": Fail, "res.swap": Warn, "docker.conflicts": Fail, "time.skew": Fail, "sec.selinux": Pass} {
		if got := status(r, id); got != want {
			t.Errorf("%s = %s, want %s", id, got, want)
		}
	}
	if status(r, "kernel.watchdog") != "missing" {
		t.Error("LB nodes do not need a watchdog")
	}
	if s := Script(r, ""); !strings.Contains(s, "# apt-get remove -y docker.io") {
		t.Errorf("ubuntu script:\n%s", s)
	}
}
