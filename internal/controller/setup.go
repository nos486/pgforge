package controller

// First setup from the panel: the user names a few servers and how to log in
// to them; PgFort looks at each one, proposes what runs where, and after one
// review installs everything. Three calls:
//
//	POST /api/v1/setup/probe    look at the servers over SSH (nothing changes)
//	POST /api/v1/setup/propose  roles, network and parameters for those servers
//	POST /api/v1/setup/install  store version 1, bootstrap every server, roll out
//
// SSH is used only here, as in "pgfort bootstrap" (plan §1b.3). The login is
// part of the request, lives in memory for the length of the job and is never
// stored or logged. Install is safe to repeat: every step is idempotent, so a
// failed setup is continued by sending the same request again.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	_ "time/tzdata" // the controller image has no zone files; the setup checks zone names

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgfort/internal/bootstrap"
	"github.com/nos486/pgfort/internal/doctor"
	"github.com/nos486/pgfort/internal/orchestrator"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/sizing"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/sshx"
	"github.com/nos486/pgfort/internal/standards"
	"github.com/nos486/pgfort/internal/store"
	"github.com/nos486/pgfort/internal/tune"
)

// SetupSSH is how the controller logs in to the servers during setup.
type SetupSSH struct {
	User string `json:"user"`
	Port int    `json:"port,omitempty"`
	// Key is a private key (OpenSSH or PEM text); Password is the alternative.
	Key      string `json:"key,omitempty"`
	Password string `json:"password,omitempty"`
}

// SetupRemote is an open SSH connection and the host key it showed.
type SetupRemote struct {
	sshx.Remote
	HostKey string
}

// SetupDialer opens the SSH connection of setup; tests replace it.
type SetupDialer func(ctx context.Context, ip string, login SetupSSH, pin string) (*SetupRemote, error)

func dialSetup(ctx context.Context, ip string, login SetupSSH, pin string) (*SetupRemote, error) {
	cfg := sshx.Config{User: login.User, Password: login.Password, HostKey: pin, Timeout: 10 * time.Second}
	if cfg.User == "" {
		cfg.User = "root"
	}
	port := login.Port
	if port == 0 {
		port = 22
	}
	cfg.Addr = net.JoinHostPort(ip, strconv.Itoa(port))
	if strings.TrimSpace(login.Key) != "" {
		signer, err := sshx.ParseKey([]byte(login.Key))
		if err != nil {
			return nil, fmt.Errorf("the private key cannot be read: %w", err)
		}
		cfg.Signer = signer
	}
	if cfg.Signer == nil && cfg.Password == "" {
		return nil, errors.New("a private key or a password is required")
	}
	cl, err := sshx.Dial(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &SetupRemote{Remote: cl, HostKey: cl.HostKey}, nil
}

func (s *Server) setupDial() SetupDialer {
	if s.SetupDial != nil {
		return s.SetupDial
	}
	return dialSetup
}

// ProbedServer is what setup learned about one server.
type ProbedServer struct {
	IP    string `json:"ip"`
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
	// HostKey is the SSH host key fingerprint; install connects only to it.
	HostKey string `json:"host_key,omitempty"`
	Name    string `json:"name,omitempty"`
	OS      string `json:"os,omitempty"`
	CPUs    int    `json:"cpus,omitempty"`
	RAMMB   int    `json:"ram_mb,omitempty"`
	// DiskFreeGB is the free space where PgFort keeps its data (/app).
	DiskFreeGB int    `json:"disk_free_gb,omitempty"`
	Interface  string `json:"interface,omitempty"`
	// CIDR is the network of IP as the server has it configured.
	CIDR string `json:"cidr,omitempty"`
	// Controller is true for the server this controller runs on.
	Controller bool `json:"controller,omitempty"`
	// Problems are failed required checks that setup does not repair itself.
	Problems []doctor.Check `json:"problems,omitempty"`
	// Installs are the packages setup will add from the bundle.
	Installs []string `json:"installs,omitempty"`
	Warnings int      `json:"warnings,omitempty"`
	// Others are the running containers that are not PgFort's, Busy the ports
	// that something other than PgFort uses, and UsedMB the memory in use.
	Others []string `json:"others,omitempty"`
	Busy   []int    `json:"busy,omitempty"`
	UsedMB int      `json:"used_mb,omitempty"`
}

type probeRequest struct {
	Servers []string `json:"servers"`
	SSH     SetupSSH `json:"ssh"`
	// InUse: the servers run other programs, which must go on.
	InUse bool `json:"in_use,omitempty"`
	// Cluster is the cluster the server is meant for: its servers_in_use counts.
	Cluster string `json:"cluster,omitempty"`
}

// maxSetupServers bounds one setup; a cluster is a handful of servers.
const maxSetupServers = 32

func cleanIPs(in []string) ([]string, error) {
	seen := map[string]bool{}
	var out []string
	for _, raw := range in {
		a, err := netip.ParseAddr(strings.TrimSpace(raw))
		if err != nil || !a.Is4() {
			return nil, fmt.Errorf("%q is not an IPv4 address", raw)
		}
		if !seen[a.String()] {
			seen[a.String()] = true
			out = append(out, a.String())
		}
	}
	if len(out) == 0 {
		return nil, errors.New("add at least one server")
	}
	if len(out) > maxSetupServers {
		return nil, fmt.Errorf("at most %d servers in one setup", maxSetupServers)
	}
	return out, nil
}

// setupProbe looks at every server in parallel. It changes nothing on them.
func (s *Server) setupProbe(w http.ResponseWriter, r *http.Request) {
	var in probeRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	ips, err := cleanIPs(in.Servers)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if in.Cluster != "" {
		row, err := s.Store.GetCluster(r.Context(), in.Cluster)
		if err != nil {
			writeStoreErr(w, err)
			return
		}
		if c, _, err := parseSpec(strings.NewReader(row.Spec)); err == nil {
			in.InUse = in.InUse || c.ServersInUse
		}
	}
	out := make([]ProbedServer, len(ips))
	var wg sync.WaitGroup
	for i, ip := range ips {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(r.Context(), 90*time.Second)
			defer cancel()
			out[i] = s.probeOne(ctx, ip, in.SSH, in.InUse)
		}()
	}
	wg.Wait()
	_ = s.Store.Audit(r.Context(), actor(r), "setup.probe", "", strings.Join(ips, ", "))
	writeJSON(w, http.StatusOK, map[string]any{"servers": out})
}

func (s *Server) probeOne(ctx context.Context, ip string, login SetupSSH, inUse bool) ProbedServer {
	p := ProbedServer{IP: ip}
	rm, err := s.setupDial()(ctx, ip, login, "")
	if err != nil {
		p.Error = sshHint(err)
		return p
	}
	defer rm.Close()
	p.HostKey = rm.HostKey
	rep := doctor.Run(ctx, sshx.Host{R: rm, Ctx: ctx}, doctor.Options{Compat: s.Compat, PGMaj: 18, Clock: s.now, InUse: inUse, NoWatchdog: inUse})
	p.OS, p.CPUs, p.RAMMB = rep.OS.Pretty, rep.CPUs, rep.MemMB
	p.Busy, p.UsedMB = rep.Busy, rep.MemUsedMB
	for _, x := range rep.Others {
		if x.Running {
			p.Others = append(p.Others, x.Name)
		}
	}
	repo := bootstrap.Repo(s.Packages, rep.OS)
	for _, ch := range rep.Checks {
		pkgs := bootstrap.Installable(ch)
		switch {
		case repo != "" && len(pkgs) > 0:
			p.Installs = append(p.Installs, pkgs...)
		case ch.Status == doctor.Fail && ch.Required && !bootstrap.FixedByStandards(ch.ID, inUse):
			p.Problems = append(p.Problems, ch)
		case ch.Status == doctor.Fail || ch.Status == doctor.Warn:
			p.Warnings++
		}
	}
	if out, err := rm.Run(ctx, "hostname -s 2>/dev/null || hostname", nil); err == nil {
		p.Name = serverName(out)
	}
	if out, err := rm.Run(ctx, "ip -o -4 addr show", nil); err == nil {
		p.Interface, p.CIDR = ifaceOf(out, ip)
	}
	if out, err := rm.Run(ctx, "df -Pk /app 2>/dev/null || df -Pk /", nil); err == nil {
		p.DiskFreeGB = dfFreeGB(out)
	}
	if out, err := rm.Run(ctx, "if [ -d /app/pgfort/data ]; then echo yes; fi", nil); err == nil {
		p.Controller = strings.TrimSpace(out) == "yes"
	}
	if ch := s.leftover(ctx, rm.Remote, ip, p.Controller); ch != nil {
		p.Problems = append(p.Problems, *ch)
	}
	p.OK = true
	return p
}

// dfFreeGB reads the available space from "df -Pk" of one path.
func dfFreeGB(out string) int {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	f := strings.Fields(lines[len(lines)-1])
	if len(f) < 4 {
		return 0
	}
	kb, err := strconv.ParseInt(f[3], 10, 64)
	if err != nil || kb < 0 {
		return 0
	}
	return int(kb >> 20)
}

// sshHint turns the common SSH failures into something a person can act on.
func sshHint(err error) string {
	msg := err.Error()
	switch {
	case strings.Contains(msg, "unable to authenticate"):
		return "The server refused the login. Check the user and the key or password."
	case strings.Contains(msg, "connection refused"):
		return "Nothing answers on the SSH port. Check the address and the port."
	case strings.Contains(msg, "i/o timeout") || errors.Is(err, context.DeadlineExceeded):
		return "The server does not answer. Check the address and that the controller can reach it."
	case errors.Is(err, sshx.ErrHostKeyMismatch):
		return "The server shows a different SSH host key than when it was checked. Check the servers again if it was reinstalled: " + msg
	}
	return msg
}

// serverName makes a host name usable as a server name of the spec.
func serverName(host string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(strings.TrimSpace(host)) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '-':
			b.WriteRune(r)
		case r == '_' || r == '.':
			b.WriteRune('-')
		}
	}
	return strings.Trim(b.String(), "-")
}

// ifaceOf finds the interface and network of ip in "ip -o -4 addr show".
func ifaceOf(out, ip string) (iface, cidr string) {
	for _, line := range strings.Split(out, "\n") {
		f := strings.Fields(line)
		for i := 2; i+1 < len(f); i++ {
			if f[i] != "inet" {
				continue
			}
			p, err := netip.ParsePrefix(f[i+1])
			if err == nil && p.Addr().String() == ip {
				return f[1], p.Masked().String()
			}
		}
	}
	return "", ""
}

// ---- proposal ----------------------------------------------------------------

// SetupServer is one server of a proposal request (the facts of a probe).
type SetupServer struct {
	IP         string `json:"ip"`
	Name       string `json:"name,omitempty"`
	CPUs       int    `json:"cpus,omitempty"`
	RAMMB      int    `json:"ram_mb,omitempty"`
	DiskFreeGB int    `json:"disk_free_gb,omitempty"`
	Interface  string `json:"interface,omitempty"`
	CIDR       string `json:"cidr,omitempty"`
	Controller bool   `json:"controller,omitempty"`
	// What else runs there, as the probe saw it.
	Others []string `json:"others,omitempty"`
	Busy   []int    `json:"busy,omitempty"`
	UsedMB int      `json:"used_mb,omitempty"`
}

// SetupRequest asks for a proposal.
type SetupRequest struct {
	Name    string        `json:"name"`
	Servers []SetupServer `json:"servers"`
	// VIP is the free address clients connect to (not needed for one or two servers).
	VIP string `json:"vip,omitempty"`
	// ClientNets are the networks of the applications; default: the servers' network.
	ClientNets []string `json:"client_nets,omitempty"`
	// AdminNets are the networks the people who manage the cluster work
	// from: only they and the servers' own network reach SSH and this panel
	// once the firewall is loaded.
	AdminNets []string `json:"admin_nets,omitempty"`
	// Timezone is the IANA zone the backup schedules and the maintenance
	// window are read in (default UTC), usually the browser's.
	Timezone string `json:"timezone,omitempty"`
	// InUse: the servers run other programs, which must go on (spec.ServersInUse).
	InUse bool `json:"in_use,omitempty"`
	// Ports are the ports somebody chose; the others are left to PgFort.
	Ports spec.Ports `json:"ports,omitzero"`
	// Firewall is network.firewall; empty: none on servers in use, else the default.
	Firewall string `json:"firewall,omitempty"`
	// From is the address the request came from, which must stay allowed.
	From string `json:"-"`
	// Shared is what other clusters already run on the controller server.
	Shared *SharedController `json:"-"`
}

// SharedController sums up the other clusters of a controller server.
type SharedController struct {
	Clusters    []string
	Roles       map[spec.Role]bool
	BackupPorts map[int]bool
	// The server has one agent, one node exporter and one firewall.
	Agent, NodeExporter int
	Firewall            string
}

func (s *SharedController) who() string {
	if len(s.Clusters) == 1 {
		return fmt.Sprintf("cluster %q", s.Clusters[0])
	}
	return fmt.Sprintf("%d other clusters", len(s.Clusters))
}

// Proposal is a full cluster description and why it looks that way.
type Proposal struct {
	Spec *spec.Cluster `json:"spec"`
	// Notes say in plain words what was decided, one per decision.
	Notes []string `json:"notes"`
	// Needs lists what the user still has to supply (for example "vip").
	Needs []string `json:"needs,omitempty"`
}

// Propose lays a cluster out on the given servers: the largest machines run
// PostgreSQL, the smallest carry the load balancers and the backup
// repository, and the memory settings follow the smallest database server.
// It needs the controller's own server among them.
func Propose(in SetupRequest) (*Proposal, error) {
	var ctl *SetupServer
	var rest []SetupServer
	for i := range in.Servers {
		sv := in.Servers[i]
		if sv.Controller && ctl == nil {
			ctl = &sv
			continue
		}
		sv.Controller = false
		rest = append(rest, sv)
	}
	if ctl == nil {
		return nil, errors.New("the server this panel runs on is not in the list; add its address so it can be managed and can hold the backups")
	}
	sort.SliceStable(rest, func(i, j int) bool { return rest[i].RAMMB > rest[j].RAMMB })

	p := &Proposal{}
	note := func(format string, a ...any) { p.Notes = append(p.Notes, fmt.Sprintf(format, a...)) }
	roles := map[string][]spec.Role{}
	give := func(sv SetupServer, r ...spec.Role) { roles[sv.IP] = append(roles[sv.IP], r...) }
	give(*ctl, spec.RoleController)

	// Network: the one most servers are in. A server of another datacenter gets
	// access rules of its own, but the load balancers share one address and
	// have to be in the same network.
	cidr, inside := "", 0
	for _, sv := range append([]SetupServer{*ctl}, rest...) {
		if n := len(inNetwork(sv.CIDR, in.Servers)); n > inside {
			cidr, inside = sv.CIDR, n
		}
	}

	c := &spec.Cluster{Name: in.Name}
	n := len(rest)
	if sh := in.Shared; sh != nil {
		switch {
		case sh.Roles[spec.RoleDB]:
			return nil, fmt.Errorf("a database of %s runs on the controller server, so the server cannot serve a second cluster; move that database to its own server first", sh.who())
		case n == 0:
			return nil, fmt.Errorf("the controller server already works for %s; add at least one server for the database of this cluster", sh.who())
		case n == 2 && sh.Roles[spec.RoleEtcd]:
			return nil, fmt.Errorf("two database servers need a third server that helps decide who leads, and the controller server already does that for %s; add one small server", sh.who())
		}
		note("The controller server is shared with %s. The clusters are otherwise separate.", sh.who())
	}
	var db []SetupServer
	switch {
	case n == 0:
		c.Profile = spec.ProfileLab
		db = []SetupServer{*ctl}
		give(*ctl, spec.RoleDB, spec.RoleEtcd, spec.RoleRepo)
		note("One server: everything runs on it. This is a lab layout with no failover; add servers for a cluster that survives a failure.")
	case n == 1:
		c.Profile = spec.ProfileLab
		db = rest[:1]
		give(rest[0], spec.RoleDB, spec.RoleEtcd)
		give(*ctl, spec.RoleRepo)
		note("One database server: a lab layout with no failover. Backups go to the controller server.")
	case n == 2:
		c.Profile = spec.ProfileMinimalWitness
		db = rest[:2]
		for _, sv := range db {
			give(sv, spec.RoleDB, spec.RoleEtcd, spec.RoleLB)
		}
		give(*ctl, spec.RoleEtcd, spec.RoleRepo)
		note("Two database servers: one leads, the other follows and takes over on failure. The controller server is the third voter that decides who leads, and holds the backups.")
		note("The load balancers run on the two database servers.")
	case n <= 4:
		c.Profile = spec.ProfileMinimalHA
		db = rest[:3]
		// Every database server carries a load balancer, except one outside the
		// network of the others when two are left without it.
		near := inNetwork(cidr, db)
		for _, sv := range db {
			give(sv, spec.RoleDB, spec.RoleEtcd)
			if len(near) < 2 || near[sv.IP] {
				give(sv, spec.RoleLB)
			}
		}
		note("Three database servers: one leads and two follow; the cluster survives the loss of any one of them.")
		if len(near) == 2 {
			note("The load balancers run on the two database servers that are in one network.")
		} else {
			note("The load balancers run on the three database servers.")
		}
		if n == 4 {
			give(rest[3], spec.RoleRepo)
			note("%s is the smallest server and holds the backups.", rest[3].label())
		} else {
			give(*ctl, spec.RoleRepo)
			note("Backups go to the controller server.")
		}
	default:
		c.Profile = spec.ProfileStandard
		// Smallest two: load balancers. With six or more, the next one holds the backups.
		lb := rest[n-2:]
		others := rest[:n-2]
		for _, sv := range lb {
			give(sv, spec.RoleLB)
		}
		note("%s and %s are the smallest servers and run the load balancers.", lb[0].label(), lb[1].label())
		if len(others) >= 4 {
			repo := others[len(others)-1]
			others = others[:len(others)-1]
			give(repo, spec.RoleRepo)
			note("%s holds the backups.", repo.label())
		} else {
			give(*ctl, spec.RoleRepo)
			note("Backups go to the controller server.")
		}
		db = others
		for i, sv := range db {
			give(sv, spec.RoleDB)
			if i < 3 {
				give(sv, spec.RoleEtcd)
			}
		}
		note("%d database servers: one leads and the others follow; the cluster survives the loss of any one of them.", len(db))
	}

	// Names: the host name when it is usable and unique, else a role-based one.
	used := map[string]bool{}
	name := func(sv SetupServer, fallback string) string {
		nm := serverName(sv.Name)
		if nm == "" || nm == "localhost" || used[nm] {
			nm = fallback
		}
		for i := 2; used[nm]; i++ {
			nm = fmt.Sprintf("%s-%d", fallback, i)
		}
		used[nm] = true
		return nm
	}
	add := func(sv SetupServer, fallback string) {
		rs := roles[sv.IP]
		out := spec.Server{Name: name(sv, fallback), IP: sv.IP, Roles: rs, RAMMB: sv.RAMMB, CPUs: sv.CPUs}
		for _, r := range rs {
			if r == spec.RoleLB {
				out.Interface = sv.Interface
			}
		}
		c.Servers = append(c.Servers, out)
	}
	dbIP := map[string]bool{}
	for i, sv := range db {
		dbIP[sv.IP] = true
		if sv.IP != ctl.IP {
			add(sv, fmt.Sprintf("pg-node%d", i+1))
		}
	}
	i := 0
	for _, sv := range rest {
		if dbIP[sv.IP] {
			continue
		}
		i++
		fallback := "server" + strconv.Itoa(i)
		switch rs := roles[sv.IP]; {
		case len(rs) > 0 && rs[0] == spec.RoleLB:
			fallback = "lb" + strconv.Itoa(i)
		case len(rs) > 0 && rs[0] == spec.RoleRepo:
			fallback = "repo"
		}
		add(sv, fallback)
	}
	add(*ctl, "controller")

	if inside < len(in.Servers) && cidr != "" {
		in1 := inNetwork(cidr, in.Servers)
		var out []string
		for _, sv := range in.Servers {
			if in1[sv.IP] {
				continue
			}
			out = append(out, sv.label())
			if slices.Contains(roles[sv.IP], spec.RoleLB) {
				cidr = ""
			}
		}
		if cidr == "" {
			note("The load balancers are not in one network and could not share an address; choose the roles and the cluster network by hand in the detailed setup.")
		} else {
			note("Outside the network of the other servers (%s): %s. If the link there is slow or sometimes cut, turn on \"weak network\" for that server in the detailed setup.", cidr, strings.Join(out, ", "))
		}
	}
	if cidr == "" {
		p.Needs = append(p.Needs, "cluster_cidr")
	} else {
		c.Network.ClusterCIDR = cidr
		if pfx, err := netip.ParsePrefix(cidr); err == nil {
			c.Network.VIPPrefix = pfx.Bits()
		}
	}
	for _, n := range in.ClientNets {
		if n = strings.TrimSpace(n); n != "" && !slices.Contains(c.Network.ClientNets, n) {
			c.Network.ClientNets = append(c.Network.ClientNets, n)
		}
	}
	switch {
	case len(c.Network.ClientNets) == 0 && cidr != "":
		c.Network.ClientNets = []string{cidr}
		note("Applications may connect from the servers' own network (%s) only. Enter the networks of your applications if they run elsewhere; from any other network the database address gives no answer.", cidr)
	case cidr != "" && !slices.Contains(c.Network.ClientNets, cidr):
		c.Network.ClientNets = append([]string{cidr}, c.Network.ClientNets...)
	}
	if cidr != "" {
		c.Network.AdminNets = []string{cidr}
	}
	for _, n := range in.AdminNets {
		if n = strings.TrimSpace(n); n != "" && !slices.Contains(c.Network.AdminNets, n) {
			c.Network.AdminNets = append(c.Network.AdminNets, n)
		}
	}
	// The person at the browser must not lock themselves out: the firewall
	// drops SSH and this panel from every address outside these networks.
	if in.From != "" && !inNets(in.From, c.Network.AdminNets) && in.firewall() != spec.FirewallNone {
		c.Network.AdminNets = append(c.Network.AdminNets, in.From+"/32")
		note("You are working from %s, which is outside the networks allowed to manage the cluster, so that one address was added. Enter the whole network you manage from if you also use other machines.", in.From)
	}
	if c.Profile != spec.ProfileLab {
		c.Network.VIP = strings.TrimSpace(in.VIP)
		c.Network.VRID = 57
		if c.Network.VIP == "" {
			p.Needs = append(p.Needs, "vip")
		} else {
			note("Applications connect to %s. The address moves to another load balancer when one fails.", c.Network.VIP)
		}
		c.Replication.SynchronousMode = "quorum"
		c.Replication.SynchronousNodes = 1
		note("A change is confirmed only after a second server has it, so a failover loses no confirmed data.")
	} else {
		c.Replication.SynchronousMode = "off"
	}

	// Parameters follow the smallest database server.
	minRAM := 0
	if in.InUse {
		for i := range c.Servers {
			if sv := &c.Servers[i]; sv.Has(spec.RoleDB) {
				sv.OtherRAMMB = otherRAM(in.Servers, sv.IP)
			}
		}
	}
	for _, sv := range c.With(spec.RoleDB) {
		if r := sv.OwnRAMMB(); r > 0 && (minRAM == 0 || r < minRAM) {
			minRAM = r
		}
	}
	if minRAM > 0 {
		c.Parameters = tune.Starting(minRAM)
		if in.InUse {
			if c.Parameters["huge_pages"] == "on" {
				c.Parameters["huge_pages"] = "try"
			}
			note("Memory settings are sized for %d MB of RAM on every database server. The rest stays for what runs there now; when that is gone, set other_ram_mb of the servers to 0 and take the recommended values under Settings.", minRAM)
		} else {
			note("Memory settings are sized for %d GB of RAM, the smallest database server.", (tune.Nominal(minRAM)+512)/1024)
		}
	}
	sizing.SetShm(c.Servers)
	if tz := strings.TrimSpace(in.Timezone); tz != "" && tz != "Local" {
		if _, err := time.LoadLocation(tz); err != nil {
			return nil, fmt.Errorf("the time zone %q is not known; use a name like Europe/Berlin or Asia/Tehran, or UTC", tz)
		}
		c.Timezone = tz
	}
	if err := in.hostSettings(c, note); err != nil {
		return nil, err
	}
	c.ApplyDefaults()
	// Every server for its own size, and the connections with it: a new
	// cluster starts with what the Settings page would recommend.
	if _, err := sizing.Settle(c); err != nil {
		return nil, err
	}
	perUser := 0
	for _, sv := range c.With(spec.RoleDB) {
		if len(sv.Overrides) > 0 {
			note("%s has another size than the smallest server and gets memory and connection settings of its own.", sv.Name)
		}
		if n := c.PoolPerUser(sv); perUser == 0 || n < perUser {
			perUser = n
		}
	}
	note("Applications can open %d connections. PgBouncer shares the real ones among them: each user gets up to %d at the same time in a database, and the rest wait for a moment.", c.PgBouncer.MaxClientConn, perUser)
	if len(c.Maintenance.Windows) == 0 {
		c.Maintenance.Windows = []string{spec.DefaultMaintenanceWindow}
	}
	// Where the backups and the data go, with the room that is there: both
	// were decided above by memory size alone.
	free := map[string]int{}
	for _, sv := range in.Servers {
		free[sv.IP] = sv.DiskFreeGB
	}
	for _, sv := range c.With(spec.RoleRepo) {
		if g := free[sv.IP]; g > 0 {
			note("%s keeps the backups and has %d GB free. Every full backup that is kept needs about the size of the database, so check that this is enough; another server can be chosen with Change the details.", sv.Name, g)
		}
	}
	least, where := 0, ""
	for _, sv := range c.With(spec.RoleDB) {
		if g := free[sv.IP]; g > 0 && (least == 0 || g < least) {
			least, where = g, sv.Name
		}
	}
	if least > 0 && len(c.With(spec.RoleDB)) > 1 {
		note("Every database server holds a full copy of the data. The one with the least room is %s with %d GB free, and that is the limit for the database.", where, least)
	}
	backups := ""
	if len(c.With(spec.RoleRepo)) > 0 {
		backups = "the full backup starts on Sundays at 01:00 and the others daily at 01:00, the restore test runs on Wednesdays at 04:00, and "
	}
	note("Times are in %s: %sthe maintenance window (certificate renewal, scheduled restarts) is Saturdays 03:00-05:00. Change the time zone above if the cluster's quiet hours are in another one.", c.Timezone, backups)
	if sh := in.Shared; sh != nil && sh.Roles[spec.RoleRepo] && slices.Contains(roles[ctl.IP], spec.RoleRepo) {
		c.Backup.OwnInstance = true
		for sh.BackupPorts[c.Network.Ports.PgBackRest] {
			c.Network.Ports.PgBackRest++
		}
		note("The backups of this cluster are kept apart from the other backups on the controller server, on port %d.", c.Network.Ports.PgBackRest)
	}
	p.Spec = c
	return p, nil
}

func (s SetupServer) label() string {
	if n := serverName(s.Name); n != "" {
		return n + " (" + s.IP + ")"
	}
	return s.IP
}

// sharedController finds the other clusters on the controller server of in;
// nil when there are none.
func (s *Server) sharedController(ctx context.Context, in SetupRequest) (*SharedController, error) {
	var ctl string
	for _, sv := range in.Servers {
		if sv.Controller {
			ctl = addr(sv.IP)
			break
		}
	}
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return nil, err
	}
	var out *SharedController
	for _, row := range rows {
		if row.Name == in.Name {
			continue
		}
		full, err := s.Store.GetCluster(ctx, row.Name)
		if err != nil {
			return nil, err
		}
		o, _, err := parseSpec(strings.NewReader(full.Spec))
		if err != nil {
			return nil, fmt.Errorf("cluster %s: %w", row.Name, err)
		}
		for _, t := range o.Servers {
			if addr(t.IP) != ctl {
				continue
			}
			if out == nil {
				out = &SharedController{Roles: map[spec.Role]bool{}, BackupPorts: map[int]bool{}}
			}
			out.Clusters = append(out.Clusters, o.Name)
			out.Agent, out.NodeExporter, out.Firewall = o.Network.Ports.Agent, o.Network.Ports.NodeExporter, o.FirewallOn(t)
			for _, r := range t.Roles {
				out.Roles[r] = true
			}
			if t.Has(spec.RoleRepo) {
				out.BackupPorts[o.Network.Ports.PgBackRest] = true
			}
		}
	}
	return out, nil
}

func (s *Server) setupPropose(w http.ResponseWriter, r *http.Request) {
	var in SetupRequest
	var err error
	if err = json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	in.Name = strings.TrimSpace(in.Name)
	if len(in.Servers) > maxSetupServers {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("at most %d servers in one setup", maxSetupServers))
		return
	}
	if in.Shared, err = s.sharedController(r.Context(), in); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	in.From = operatorAddr(r)
	p, err := Propose(in)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	s.newestImages(p.Spec)
	text, err := yaml.Marshal(p.Spec)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := map[string]any{"spec": p.Spec, "yaml": string(text), "notes": p.Notes, "needs": p.Needs, "small": tooSmall(p.Spec), "report": s.report(r.Context(), p.Spec),
		"from": in.From, "admin_nets": p.Spec.Network.AdminNets, "default_ports": spec.DefaultPorts()}
	// A name that is taken: an unfinished first setup may go on, a cluster
	// that was rolled out once is never replaced from here.
	if row, err := s.Store.GetCluster(r.Context(), in.Name); err == nil {
		out["exists"], out["version"] = true, row.Version
		applied, err := s.appliedVersion(r.Context(), in.Name)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		out["installed"] = applied > 0
	}
	writeJSON(w, http.StatusOK, out)
}

// newestImages lets a new cluster start with the newest bundle's images. A
// default tag stays with the first bundle's image (registry.PushKeeping), so
// a later bundle's image is named by the tag it got.
func (s *Server) newestImages(c *spec.Cluster) {
	if s.Bundles == nil || s.Bundles.Dir == "" {
		return
	}
	l, _ := s.Bundles.List()
	for _, st := range l {
		if st.Status != BundlePushed || st.Manifest == nil || st.PostgresMajor() != c.PGMajor {
			continue
		}
		for _, f := range imageFields(&c.Images) {
			for _, im := range st.Images {
				if im.Ref == *f.ref && im.Pushed != nil && im.Pushed.Repo+":"+im.Pushed.Tag != im.Ref {
					*f.ref = im.Pushed.Ref()
				}
			}
		}
		return
	}
}

// ---- install -----------------------------------------------------------------

type installRequest struct {
	YAML string   `json:"yaml"`
	SSH  SetupSSH `json:"ssh"`
	// HostKeys are the fingerprints the probe saw, by server address.
	HostKeys map[string]string `json:"host_keys"`
	// Force continues past failed required prerequisites.
	Force bool `json:"force,omitempty"`
	// Small accepts servers below the size their roles need, for a test setup.
	Small bool `json:"small,omitempty"`
	// Seen is the version of a cluster with this name that the review
	// showed (0: none). Another version by now refuses the install.
	Seen *int `json:"seen,omitempty"`
}

// errInstalled refuses a first setup over a cluster that is in use.
type errInstalled struct{ name string }

func (e errInstalled) Error() string {
	return fmt.Sprintf("a cluster named %q is installed and in use. A first setup would replace its description with a fresh one, without its users, databases and later changes. Choose another name for a new cluster, or open %s and use its page Servers to add or replace a server, or to remove a cluster that is retired from PgFort", e.name, e.name)
}

// tooSmall lists the servers below the size their roles need.
func tooSmall(c *spec.Cluster) []string {
	var out []string
	for _, sv := range c.Servers {
		if sv.CPUs == 0 && sv.RAMMB == 0 {
			continue // not known; the prerequisites step measures it
		}
		if m := doctor.TooSmall(sv.Roles, sv.CPUs, sv.RAMMB); m != "" {
			out = append(out, sv.Name+": "+m)
		}
	}
	return out
}

// setupInstall stores the cluster and starts the setup job: bootstrap every
// server over SSH, then roll the first version out. Sending it again after a
// failure continues the same setup.
func (s *Server) setupInstall(w http.ResponseWriter, r *http.Request) {
	var in installRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if s.Connect == nil || s.CA == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	if strings.TrimSpace(in.SSH.Key) == "" && in.SSH.Password == "" {
		writeErr(w, http.StatusBadRequest, errors.New("a private key or a password is required"))
		return
	}
	c, text, err := parseSpec(strings.NewReader(in.YAML))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if rep := s.report(r.Context(), c); rep.Blocked {
		writeJSON(w, http.StatusUnprocessableEntity, rep)
		return
	}
	// The firewall this installs drops SSH and the panel from every address
	// outside the admin networks. Whoever sends this must be inside them.
	from := operatorAddr(r)
	if from != "" && !inNets(from, c.Network.AdminNets) && !s.ApplyOptions.SkipFirewall && !leavesFirewall(c) {
		writeErr(w, http.StatusUnprocessableEntity, fmt.Errorf("you are connected from %s, which is not in the networks allowed to manage this cluster (%s). The firewall would close this panel and SSH for you. Add your network under \"Networks you manage from\" and try again", from, strings.Join(c.Network.AdminNets, ", ")))
		return
	}
	if small := tooSmall(c); len(small) > 0 && !in.Small && !in.Force {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"small": small,
			"error": "some servers are smaller than their roles need: " + strings.Join(small, "; ") + ". Use larger servers, or confirm that this is a test setup"})
		return
	}
	for _, sv := range c.Servers {
		if in.HostKeys[sv.IP] == "" {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("server %s (%s) was not checked; check the servers again", sv.Name, sv.IP))
			return
		}
	}
	ctx := r.Context()
	reason := strings.TrimSpace(r.Header.Get("X-PgFort-Reason"))
	if reason == "" {
		reason = "first setup from the panel"
	}
	// A repeated install continues: the cluster is stored already. A changed
	// description becomes the next version.
	version := 0
	row, err := s.Store.GetCluster(ctx, c.Name)
	if err == nil {
		applied, aerr := s.appliedVersion(ctx, c.Name)
		if aerr != nil {
			writeErr(w, http.StatusInternalServerError, aerr)
			return
		}
		if applied > 0 {
			writeErr(w, http.StatusConflict, errInstalled{c.Name})
			return
		}
	}
	if seen := 0; in.Seen != nil {
		if err == nil {
			seen = row.Version
		}
		if seen != *in.Seen {
			writeErr(w, http.StatusConflict, fmt.Errorf("the cluster %q changed since this page showed it (version %d then, %d now). Check the servers again and review the layout", c.Name, *in.Seen, seen))
			return
		}
	}
	switch {
	case err == nil && row.Spec == text:
		version = row.Version
	case err == nil:
		if s.jobs.busy(c.Name) {
			writeErr(w, http.StatusConflict, errBusy{})
			return
		}
		version, err = s.Store.PutCluster(ctx, c.Name, text, row.Version, actor(r), reason)
	case errors.Is(err, store.ErrNotFound):
		version, err = s.Store.PutCluster(ctx, c.Name, text, 0, actor(r), reason)
	}
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if err := s.storeSecretsFor(ctx, c.Name, c); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	// The registry lets a server pull as soon as it belongs to a stored cluster.
	s.registry.mu.Lock()
	s.registry.nodes = nil
	s.registry.mu.Unlock()

	opt := s.ApplyOptions
	opt.BeforeFirewallConfirm = s.operatorConfirm(from)
	rollout, err := s.rolloutJobWith(ctx, c, c.Name, version, opt)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	conn, err := s.Connect(c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	dial, login, pins := s.setupDial(), in.SSH, in.HostKeys
	opts := bootstrap.Options{Force: in.Force, AllowSmall: in.Small, Packages: s.Packages}
	s.startJob(w, r, "setup", c.Name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		if err := s.openShared(ctx, c, conn, opt, emit); err != nil {
			return "", err
		}
		var failed []string
		var mu sync.Mutex
		var wg sync.WaitGroup
		for _, sv := range c.Servers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := s.bootstrapOne(ctx, c, sv, conn, dial, login, pins[sv.IP], opts, emit); err != nil {
					mu.Lock()
					failed = append(failed, sv.Name)
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		if len(failed) > 0 {
			sort.Strings(failed)
			return "", fmt.Errorf("preparing the servers failed on %s; fix what the step reports and run the setup again", strings.Join(failed, ", "))
		}
		out, err := rollout(ctx, emit)
		if err == nil {
			s.backupSoon("system", "after the setup of cluster "+c.Name)
		}
		return out, err
	})
}

// openShared lets the new servers reach a controller server that already
// serves another cluster, or did before that one was removed: its firewall
// knows only the servers of that one, and the new ones pull their agent from
// its registry. first are the options of the first rollout.
func (s *Server) openShared(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, first orchestrator.Options, emit func(orchestrator.Event)) error {
	if render.SameController == nil {
		return nil
	}
	others, err := render.SameController(c)
	if err != nil {
		return err
	}
	if len(others) > 0 { // the networks of the others stay in
		return s.openController(ctx, c, conn, s.ApplyOptions, emit)
	}
	if served, err := s.servedRemoved(ctx, c); err != nil || !served {
		return err
	}
	return s.openController(ctx, c, conn, first, emit)
}

// openController writes the firewall of the controller server of c, so that
// servers that are new in c reach its registry.
func (s *Server) openController(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, opt orchestrator.Options, emit func(orchestrator.Event)) error {
	for _, sv := range c.With(spec.RoleController) {
		n := conn.Nodes[sv.Name]
		if n == nil {
			continue
		}
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := n.Facts(pctx)
		cancel()
		if err != nil {
			continue // the server is prepared from the start
		}
		emit(orchestrator.Event{Stage: "firewall", Node: sv.Name, Status: orchestrator.Started, Detail: "open the controller server for the new servers"})
		if err := orchestrator.WriteFirewall(ctx, c, n, sv, opt); err != nil {
			emit(orchestrator.Event{Stage: "firewall", Node: sv.Name, Status: orchestrator.Failed, Detail: err.Error()})
			return fmt.Errorf("the firewall of the controller server %s could not be opened for the new servers: %w", sv.Name, err)
		}
		emit(orchestrator.Event{Stage: "firewall", Node: sv.Name, Status: orchestrator.OK, Detail: "the new servers can reach the registry"})
	}
	return nil
}

// bootstrapOne prepares one server and reports each step as a job event.
func (s *Server) bootstrapOne(ctx context.Context, c *spec.Cluster, sv spec.Server, conn *orchestrator.Conn, dial SetupDialer, login SetupSSH, pin string, opts bootstrap.Options, emit func(orchestrator.Event)) error {
	fail := func(stage string, err error) error {
		emit(orchestrator.Event{Stage: stage, Node: sv.Name, Status: orchestrator.Failed, Detail: err.Error()})
		return err
	}
	// An agent that already answers was prepared by an earlier run.
	if node, ok := conn.Nodes[sv.Name]; ok && node != nil {
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		f, err := node.Facts(pctx)
		cancel()
		if err == nil {
			if len(sv.Roles) > 1 && sv.Has(spec.RoleController) {
				// It may be prepared for another cluster, without this one's roles.
				rm, err := dial(ctx, sv.IP, login, pin)
				if err != nil {
					return fail("prepare", errors.New(sshHint(err)))
				}
				defer rm.Close()
				if out, err := rm.Run(ctx, "sh -es", []byte(standards.DirScript(c, sv))); err != nil {
					return fail("prepare", fmt.Errorf("the directories could not be made: %w %s", err, strings.TrimSpace(out)))
				}
			}
			emit(orchestrator.Event{Stage: "prepare", Node: sv.Name, Status: orchestrator.Skipped, Detail: "agent " + f.AgentVer + " already answers"})
			return nil
		}
	}
	emit(orchestrator.Event{Stage: "connect", Node: sv.Name, Status: orchestrator.Started, Detail: sv.IP})
	rm, err := dial(ctx, sv.IP, login, pin)
	if err != nil {
		return fail("connect", errors.New(sshHint(err)))
	}
	defer rm.Close()
	opts.Cluster, opts.Server, opts.CA, opts.Compat, opts.Remote = c, sv, s.CA, s.Compat, rm.Remote
	opts.PullImage, opts.Now = true, s.now
	opts.Probe = func(ctx context.Context, sv spec.Server) (string, error) {
		f, err := conn.Nodes[sv.Name].Facts(ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("agent %s on %s %s", f.AgentVer, f.OSID, f.OSVersion), nil
	}
	opts.Progress = func(st bootstrap.Step) {
		status := orchestrator.OK
		switch st.Status {
		case bootstrap.Failed:
			status = orchestrator.Failed
		case bootstrap.Started:
			status = orchestrator.Started
		}
		emit(orchestrator.Event{Stage: st.Name, Node: sv.Name, Status: status, Detail: st.Detail})
	}
	res, err := bootstrap.Run(ctx, opts)
	if err != nil && errors.Is(err, bootstrap.ErrNotReady) && res != nil {
		for _, ch := range res.Report.Checks {
			if ch.Required && ch.Status == doctor.Fail && !bootstrap.FixedByStandards(ch.ID, c.ServersInUse) {
				d := ch.Title + ": " + ch.Detail
				if ch.Fix != "" {
					d += " Fix: " + ch.Fix
				}
				emit(orchestrator.Event{Stage: "prerequisites", Node: sv.Name, Status: orchestrator.Failed, Detail: d})
			}
		}
	}
	return err
}

// inNetwork tells which servers are in a network, by address.
func inNetwork(cidr string, servers []SetupServer) map[string]bool {
	out := map[string]bool{}
	p, err := netip.ParsePrefix(cidr)
	if err != nil {
		return out
	}
	for _, sv := range servers {
		if a, err := netip.ParseAddr(sv.IP); err == nil && p.Contains(a) {
			out[sv.IP] = true
		}
	}
	return out
}
