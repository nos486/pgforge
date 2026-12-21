package agent

import (
	"bufio"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
)

// Facts are read-only host facts used by the prerequisites doctor (plan §5c)
// and checked against compat.yaml.
type Facts struct {
	Hostname   string `json:"hostname"`
	OSID       string `json:"os_id"`
	OSVersion  string `json:"os_version"`
	OSPretty   string `json:"os_pretty"`
	Kernel     string `json:"kernel"`
	Arch       string `json:"arch"`
	CPUs       int    `json:"cpus"`
	MemTotalMB int    `json:"mem_total_mb"`
	CgroupV2   bool   `json:"cgroup_v2"`
	SELinux    string `json:"selinux"`
	Watchdog   bool   `json:"watchdog"`
	AppFreeMB  int64  `json:"app_free_mb"`
	AgentVer   string `json:"agent_version"`
	// Addresses are the host's IP addresses (the agent uses host networking),
	// so the controller can tell which load balancer holds the VIP.
	Addresses []string `json:"addresses,omitempty"`
}

// root lets tests point fact gathering at a fake filesystem.
var root = "/"

// SetHostRoot points fact gathering at the host filesystem (e.g. "/host" in the agent container).
func SetHostRoot(r string) { root = r }

func rp(p string) string { return strings.TrimSuffix(root, "/") + p }

// Gather collects host facts. Missing sources leave fields empty.
func Gather(version string) Facts {
	f := Facts{Arch: runtime.GOARCH, CPUs: runtime.NumCPU(), AgentVer: version}
	f.Hostname, _ = os.Hostname()
	if kv := parseOSRelease(rp("/etc/os-release")); kv != nil {
		f.OSID, f.OSVersion, f.OSPretty = kv["ID"], kv["VERSION_ID"], kv["PRETTY_NAME"]
	}
	if b, err := os.ReadFile(rp("/proc/sys/kernel/osrelease")); err == nil {
		f.Kernel = strings.TrimSpace(string(b))
	}
	f.MemTotalMB = memTotalMB(rp("/proc/meminfo"))
	if _, err := os.Stat(rp("/sys/fs/cgroup/cgroup.controllers")); err == nil {
		f.CgroupV2 = true
	}
	if b, err := os.ReadFile(rp("/sys/fs/selinux/enforce")); err == nil {
		if strings.TrimSpace(string(b)) == "1" {
			f.SELinux = "enforcing"
		} else {
			f.SELinux = "permissive"
		}
	} else {
		f.SELinux = "disabled"
	}
	if _, err := os.Stat(rp("/dev/watchdog")); err == nil {
		f.Watchdog = true
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(rp("/app"), &st); err == nil {
		f.AppFreeMB = int64(st.Bavail) * int64(st.Bsize) >> 20
	}
	if addrs, err := net.InterfaceAddrs(); err == nil {
		for _, a := range addrs {
			if ipn, ok := a.(*net.IPNet); ok {
				f.Addresses = append(f.Addresses, ipn.IP.String())
			}
		}
	}
	return f
}

func parseOSRelease(p string) map[string]string {
	fh, err := os.Open(p)
	if err != nil {
		return nil
	}
	defer fh.Close()
	kv := map[string]string{}
	sc := bufio.NewScanner(fh)
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), "=")
		if !ok {
			continue
		}
		kv[k] = strings.Trim(v, `"'`)
	}
	return kv
}

func memTotalMB(p string) int {
	fh, err := os.Open(p)
	if err != nil {
		return 0
	}
	defer fh.Close()
	sc := bufio.NewScanner(fh)
	for sc.Scan() {
		if f := strings.Fields(sc.Text()); len(f) >= 2 && f[0] == "MemTotal:" {
			kb, _ := strconv.Atoi(f[1])
			return kb / 1024
		}
	}
	return 0
}
