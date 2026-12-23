package spec

import (
	"fmt"
	"net/netip"
	"regexp"
	"slices"
	"strings"

	"github.com/nos486/pgforge/internal/cron"
)

// DR site (plan §3.2 profile DR, §11.24). Two independent clusters, each
// with its own etcd: the primary site keeps a permanent physical slot for
// the DR site, and the DR site is a Patroni standby cluster whose
// standby_leader streams from the primary site's VIP (or only replays the
// primary site's WAL archive on repo2 over a weak link). Promotion is always
// manual: two sites without a third arbiter cannot decide it safely.
type DR struct {
	// Primary-site side.

	// SiteSlot keeps the permanent physical slot SlotName on this cluster
	// for a DR site (Patroni permanent slots: it survives failovers).
	SiteSlot bool `yaml:"site_slot,omitempty" json:"site_slot,omitempty"`
	// SlotName is the permanent slot (default dr_site).
	SlotName string `yaml:"slot_name,omitempty" json:"slot_name,omitempty"`
	// SiteNets are the other site's networks: they may replicate (pg_hba)
	// and reach the rw_direct port on the VIP (firewall). On a DR site they
	// prepare the reverse direction (failback, planned switchover).
	SiteNets []string `yaml:"site_nets,omitempty" json:"site_nets,omitempty"`

	// ArchiveGaps are timelines on which another site was the primary one.
	// This site's own archive has nothing of them, or WAL that it wrote after
	// it had been replaced: no standby may replay that. PGForge writes them at
	// a promotion.
	ArchiveGaps []TimelineRange `yaml:"archive_gaps,omitempty" json:"archive_gaps,omitempty"`

	// DR-site side.

	// OwnTimeline is the last timeline on which this site was the primary one,
	// 0 when that is not known or it never was. PGForge writes it.
	OwnTimeline int `yaml:"own_timeline,omitempty" json:"own_timeline,omitempty"`
	// StandbyOf makes this cluster a standby cluster of the primary site.
	StandbyOf *StandbyOf `yaml:"standby_of,omitempty" json:"standby_of,omitempty"`
	// DrillSchedule runs the non-disruptive readiness drill (cron, cluster
	// time zone; default quarterly, "off" disables it).
	DrillSchedule string `yaml:"drill_schedule,omitempty" json:"drill_schedule,omitempty"`
	// RTOTarget and RPOTarget are the agreed objectives a drill report is
	// compared with (durations such as 15m; RPO also as bytes, e.g. 16MB).
	RTOTarget string `yaml:"rto_target,omitempty" json:"rto_target,omitempty"`
	RPOTarget string `yaml:"rpo_target,omitempty" json:"rpo_target,omitempty"`
}

// TimelineRange is a range of PostgreSQL timelines, both ends included.
type TimelineRange struct {
	From int `yaml:"from" json:"from"`
	To   int `yaml:"to" json:"to"`
}

// EndGap is for a DR site that becomes the primary one. last is the timeline it
// follows until then.
func (d *DR) EndGap(last int) {
	if last > d.OwnTimeline {
		d.ArchiveGaps = append(slices.Clone(d.ArchiveGaps), TimelineRange{d.OwnTimeline + 1, last})
	}
	d.OwnTimeline = 0
}

// StandbyOf is Patroni's standby_cluster block, plus where it comes from.
type StandbyOf struct {
	// Cluster is the primary site's cluster on this controller. The
	// controller fills host, port and archive from it, copies the shared
	// secrets and compares parameters.
	Cluster string `yaml:"cluster,omitempty" json:"cluster,omitempty"`
	// Host and Port reach the primary site's PostgreSQL directly: its VIP
	// and the rw_direct port (replication cannot pass PgBouncer).
	Host string `yaml:"host,omitempty" json:"host,omitempty"`
	Port int    `yaml:"port,omitempty" json:"port,omitempty"`
	// Source is "stream" (streaming, with the archive as fallback when it
	// is set) or "archive" (replay the WAL archive only: a weak link).
	Source string `yaml:"source,omitempty" json:"source,omitempty"`
	// SlotName is the primary site's permanent slot (default dr_site).
	SlotName string `yaml:"slot_name,omitempty" json:"slot_name,omitempty"`
	// Archive is the primary site's repo2, read-only from the DR site.
	Archive *DRArchive `yaml:"archive,omitempty" json:"archive,omitempty"`
}

// DRArchive is the primary site's second repository as seen from the DR
// site: restore_command and the pgBackRest replica method read from it.
type DRArchive struct {
	Stanza   string `yaml:"stanza" json:"stanza"`
	Type     string `yaml:"type" json:"type"` // minio | s3
	Endpoint string `yaml:"endpoint" json:"endpoint"`
	Bucket   string `yaml:"bucket" json:"bucket"`
	Region   string `yaml:"region" json:"region"`
	URIStyle string `yaml:"uri_style" json:"uri_style"`
	Path     string `yaml:"path" json:"path"`
	Cipher   bool   `yaml:"cipher,omitempty" json:"cipher,omitempty"`
	// Gaps is the primary site's dr.archive_gaps.
	Gaps []TimelineRange `yaml:"gaps,omitempty" json:"gaps,omitempty"`
}

// DR sources.
const (
	DRSourceStream  = "stream"
	DRSourceArchive = "archive"
)

// DefaultDRSlot is the primary site's permanent slot for the DR site.
const DefaultDRSlot = "dr_site"

// DefaultDrillSchedule is quarterly: 03:00 on the 1st of January, April,
// July and October.
const DefaultDrillSchedule = "0 3 1 1,4,7,10 *"

// Secrets the DR site copies from the primary site. The DR site's data is a
// physical copy of the primary, so its roles' passwords are the primary's;
// Patroni, PgBouncer and the exporters on the DR site must use the same.
var DRSharedSecrets = []string{"pg_superuser", "pg_replication", "pg_rewind", "pg_monitor", "pgbouncer_auth"}

// DRSharedSecretPrefixes are copied too (application users).
var DRSharedSecretPrefixes = []string{"user_"}

// Secrets of the primary site's archive, held by the DR site.
const (
	SecretDRSourceKey       = "dr_source_s3_key"
	SecretDRSourceKeySecret = "dr_source_s3_key_secret"
	SecretDRSourceCipher    = "dr_source_cipher"
)

// IsStandbyCluster reports whether this cluster is a DR site.
func (c *Cluster) IsStandbyCluster() bool { return c.DR.StandbyOf != nil }

// DRSlot is the name of the permanent DR slot ("" when there is none).
func (c *Cluster) DRSlot() string {
	if !c.DR.SiteSlot {
		return ""
	}
	return c.DR.SlotName
}

// DRArchiveEnabled reports whether the DR site reads the primary's archive.
func (c *Cluster) DRArchiveEnabled() bool {
	return c.DR.StandbyOf != nil && c.DR.StandbyOf.Archive != nil
}

func (c *Cluster) drDefaults() {
	d := &c.DR
	if d.SiteSlot {
		setStr(&d.SlotName, DefaultDRSlot)
	}
	if so := d.StandbyOf; so != nil {
		setStr(&so.Source, DRSourceStream)
		setStr(&so.SlotName, DefaultDRSlot)
		if so.Port == 0 && so.Source == DRSourceStream {
			so.Port = DefaultPorts().RWDirect
		}
		setStr(&d.DrillSchedule, DefaultDrillSchedule)
		if a := so.Archive; a != nil {
			setStr(&a.Region, "us-east-1")
			if a.Type == Repo2MinIO {
				setStr(&a.URIStyle, "path")
			}
			setStr(&a.URIStyle, "host")
			setStr(&a.Bucket, "pgbackrest")
			setStr(&a.Path, "/"+a.Stanza)
		}
	}
}

var (
	slotNameRE = regexp.MustCompile(`^[a-z0-9_]{1,63}$`)
	stanzaRE   = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
	durationRE = regexp.MustCompile(`^[0-9]+(s|m|h)$`)
)

func (c *Cluster) validateDR() []Finding {
	d := c.DR
	var fs []Finding
	add := func(sev Severity, format string, a ...any) {
		fs = append(fs, Finding{sev, "dr", fmt.Sprintf(format, a...)})
	}
	if d.SiteSlot {
		if !slotNameRE.MatchString(d.SlotName) {
			add(Blocker, "slot_name must be 1-63 lowercase letters, digits or '_', got %q", d.SlotName)
		}
		if len(d.SiteNets) == 0 {
			add(Blocker, "site_slot needs site_nets: the DR site's networks that may replicate")
		}
	} else if len(d.SiteNets) > 0 && d.StandbyOf == nil {
		add(Blocker, "site_nets is only for a primary site (site_slot) or a DR site (standby_of)")
	}
	if len(d.SiteNets) > 0 && !c.Network.EnableRWDirect {
		add(Blocker, "the other site replicates through the VIP's rw_direct port: set network.enable_rw_direct")
	}
	for _, n := range d.SiteNets {
		p, err := netip.ParsePrefix(n)
		switch {
		case err != nil:
			add(Blocker, "invalid site_nets CIDR %q", n)
		case p.Bits() == 0:
			add(Blocker, "%s opens replication to everyone", n)
		}
	}
	so := d.StandbyOf
	gaps := d.ArchiveGaps
	if so != nil && so.Archive != nil {
		gaps = append(slices.Clone(gaps), so.Archive.Gaps...)
	}
	for _, g := range gaps {
		if g.From < 1 || g.To < g.From || g.To-g.From > 10000 {
			add(Blocker, "invalid range of timelines %d to %d in archive_gaps", g.From, g.To)
		}
	}
	if so == nil {
		if d.DrillSchedule != "" && d.DrillSchedule != "off" {
			add(Warning, "drill_schedule is only used on a DR site (standby_of)")
		}
		return fs
	}
	if d.SiteSlot {
		add(Blocker, "a cluster is either a DR site (standby_of) or keeps the DR slot (site_slot), not both; cascading DR sites are not supported")
	}
	if so.Cluster == "" || so.Cluster == c.Name || strings.ContainsAny(so.Cluster, " /:") {
		add(Blocker, "standby_of.cluster must name the primary site's cluster on this controller (got %q)", so.Cluster)
	}
	switch so.Source {
	case DRSourceStream:
		if so.Host == "" {
			add(Blocker, "standby_of.host (the primary site's VIP) is required for source stream")
		} else if _, err := netip.ParseAddr(so.Host); err != nil && !hostPortRE.MatchString(so.Host) {
			add(Blocker, "invalid standby_of.host %q", so.Host)
		}
		if so.Port < 1 || so.Port > 65535 {
			add(Blocker, "standby_of.port must be between 1 and 65535")
		}
		if !slotNameRE.MatchString(so.SlotName) {
			add(Blocker, "invalid standby_of.slot_name %q", so.SlotName)
		}
		if so.Archive == nil {
			add(Warning, "without standby_of.archive the DR site depends on the slot alone: if the slot is invalidated (max_slot_wal_keep_size) the DR site must be rebuilt")
		}
	case DRSourceArchive:
		if so.Archive == nil {
			add(Blocker, "source archive needs standby_of.archive (the primary site's repo2)")
		}
		if so.Host != "" {
			add(Blocker, "source archive does not stream: remove standby_of.host")
		}
		add(Info, "archive-only replay: the DR site is behind by at least the archive_timeout of the primary site")
	default:
		add(Blocker, "standby_of.source must be %q or %q, got %q", DRSourceStream, DRSourceArchive, so.Source)
	}
	if a := so.Archive; a != nil {
		switch a.Type {
		case Repo2MinIO, Repo2S3:
		default:
			add(Blocker, "standby_of.archive.type must be %q or %q", Repo2MinIO, Repo2S3)
		}
		if !stanzaRE.MatchString(a.Stanza) {
			add(Blocker, "standby_of.archive.stanza is required (the primary site's stanza)")
		}
		if a.Stanza == c.Backup.Stanza {
			add(Blocker, "the DR site needs its own backup.stanza, different from the primary site's %q", a.Stanza)
		}
		if a.Endpoint == "" || !hostPortRE.MatchString(a.Endpoint) {
			add(Blocker, "standby_of.archive.endpoint must be host or host:port, got %q", a.Endpoint)
		}
		if !bucketRE.MatchString(a.Bucket) {
			add(Blocker, "invalid standby_of.archive.bucket %q", a.Bucket)
		}
		if !regionRE.MatchString(a.Region) {
			add(Blocker, "invalid standby_of.archive.region %q", a.Region)
		}
		if a.URIStyle != "path" && a.URIStyle != "host" {
			add(Blocker, "standby_of.archive.uri_style must be path or host")
		}
		if !repoPathRE.MatchString(a.Path) || strings.Contains(a.Path, "..") {
			add(Blocker, "invalid standby_of.archive.path %q", a.Path)
		}
	}
	if len(c.With(RoleRepo)) == 0 && c.Profile != ProfileLab {
		add(Warning, "the DR site has no backup repository: after a promotion it runs without backups")
	}
	if d.DrillSchedule != "off" {
		if _, err := cron.Parse(d.DrillSchedule); err != nil {
			add(Blocker, "drill_schedule: %v", err)
		}
	}
	if d.RTOTarget != "" && !durationRE.MatchString(d.RTOTarget) {
		add(Blocker, "rto_target must be a duration such as 15m, got %q", d.RTOTarget)
	}
	if d.RPOTarget != "" && !durationRE.MatchString(d.RPOTarget) && !sizeRE.MatchString(d.RPOTarget) {
		add(Blocker, "rpo_target must be a duration (30s) or a size (16MB), got %q", d.RPOTarget)
	}
	return fs
}

var sizeRE = regexp.MustCompile(`^[0-9]+(B|kB|MB|GB)$`)
