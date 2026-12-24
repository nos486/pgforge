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
	// MemAvailableMB is what the kernel can hand out without swapping.
	MemAvailableMB int `json:"mem_available_mb,omitempty"`
	SwapTotalMB    int `json:"swap_total_mb,omitempty"`
	SwapFreeMB     int `json:"swap_free_mb,omitempty"`
	HugePagesTotal int `json:"huge_pages_total,omitempty"`
	HugePagesFree  int `json:"huge_pages_free,omitempty"`
	// PostgresShmMB is /dev/shm of the PostgreSQL container that exists now
	// (0: none, or not known).
	PostgresShmMB int    `json:"postgres_shm_mb,omitempty"`
	CgroupV2      bool   `json:"cgroup_v2"`
	SELinux       string `json:"selinux"`
	Watchdog      bool   `json:"watchdog"`
	AppFreeMB     int64  `json:"app_free_mb"`
	AgentVer      string `json:"agent_version"`
	// Addresses are the host's IP addresses (the agent uses host networking),
	// so the controller can tell which load balancer holds the VIP.
	Addresses []string `json:"addresses,omitempty"`
	// BootID changes when the machine restarts.
	BootID string `json:"boot_id,omitempty"`
	// Work is long work that a restart of the agent or of a container cuts.
	Work []Work `json:"work,omitempty"`
	// ScrapeCert: this agent knows the certificate that may only read metrics.
	ScrapeCert bool `json:"scrape_cert,omitempty"`
}

// root lets tests point fact gathering at a fake filesystem.
var root = "/"

// SetHostRoot points fact gathering at the host filesystem (e.g. "/host" in the agent container).
func SetHostRoot(r string) { root = r }

// appPath finds a path under /app. The agent's container has /app where the
// host has it, not below the host root.
func appPath(p string) string {
	if _, err := os.Stat(rp(p)); err != nil {
		return p
	}
	return rp(p)
}

func rp(p string) string { return strings.TrimSuffix(root, "/") + p }

// Gather collects host facts. Missing sources leave fields empty.
func Gather(version string) Facts {
	f := Facts{Arch: runtime.GOARCH, CPUs: runtime.NumCPU(), AgentVer: version, ScrapeCert: true}
	f.Hostname, _ = os.Hostname()
	if kv := parseOSRelease(rp("/etc/os-release")); kv != nil {
		f.OSID, f.OSVersion, f.OSPretty = kv["ID"], kv["VERSION_ID"], kv["PRETTY_NAME"]
	}
	if b, err := os.ReadFile(rp("/proc/sys/kernel/osrelease")); err == nil {
		f.Kernel = strings.TrimSpace(string(b))
	}
	if b, err := os.ReadFile(rp("/proc/sys/kernel/random/boot_id")); err == nil {
		f.BootID = strings.TrimSpace(string(b))
	}
	mem := meminfo(rp("/proc/meminfo"))
	f.MemTotalMB, f.MemAvailableMB = mem["MemTotal"]/1024, mem["MemAvailable"]/1024
	f.SwapTotalMB, f.SwapFreeMB = mem["SwapTotal"]/1024, mem["SwapFree"]/1024
	f.HugePagesTotal, f.HugePagesFree = mem["HugePages_Total"], mem["HugePages_Free"]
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
	if err := syscall.Statfs(appPath("/app"), &st); err == nil {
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

// meminfo reads /proc/meminfo: sizes in kB, HugePages_* as counts.
func meminfo(p string) map[string]int {
	out := map[string]int{}
	fh, err := os.Open(p)
	if err != nil {
		return out
	}
	defer fh.Close()
	sc := bufio.NewScanner(fh)
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), ":")
		if f := strings.Fields(v); ok && len(f) > 0 {
			out[k], _ = strconv.Atoi(f[0])
		}
	}
	return out
}
