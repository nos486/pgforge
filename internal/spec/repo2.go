package spec

import (
	"fmt"
	"net"
	"regexp"
	"strconv"
	"strings"
)

// RoleMinIO runs MinIO, the S3 store of the optional second pgBackRest
// repository (backup.repo2.type: minio, plan §2, §4.1 /app/minio).
const RoleMinIO Role = "minio"

// MinIOPort is MinIO's S3 API port (TLS, bound to the server's IP only).
const MinIOPort = 9000

// Second repository types.
const (
	Repo2MinIO = "minio" // MinIO container on the server with the minio role
	Repo2S3    = "s3"    // an existing S3-compatible store
)

// Repo2 is the optional second pgBackRest repository (plan §11.9, §11.18):
// WAL is archived to both repositories, every scheduled backup runs on both
// (repo1 first), and restores and PITR can pick either one. Off when Type
// is empty.
type Repo2 struct {
	Type string `yaml:"type,omitempty" json:"type,omitempty"`
	// Endpoint is host[:port] of the S3 API (type s3 only; for minio it is
	// the minio server's IP and MinIOPort).
	Endpoint string `yaml:"endpoint,omitempty" json:"endpoint,omitempty"`
	Bucket   string `yaml:"bucket,omitempty" json:"bucket,omitempty"`
	Region   string `yaml:"region,omitempty" json:"region,omitempty"`
	// URIStyle is "path" or "host" (virtual-hosted buckets); minio uses path.
	URIStyle string `yaml:"uri_style,omitempty" json:"uri_style,omitempty"`
	// Path is the repository's prefix inside the bucket (default /<stanza>).
	Path string `yaml:"path,omitempty" json:"path,omitempty"`
	// Retention of this repository, independent of repo1 (defaults: repo1's).
	RetentionFull int `yaml:"retention_full,omitempty" json:"retention_full,omitempty"`
	RetentionDiff int `yaml:"retention_diff,omitempty" json:"retention_diff,omitempty"`
}

// Enabled reports whether the second repository is configured.
func (r Repo2) Enabled() bool { return r.Type != "" }

// Secrets holding the S3 credentials of repo2. For type minio they are
// generated (MinIO's root user); for type s3 an operator sets them through
// PUT /api/v1/clusters/{name}/backups/repo2/credentials, and PGForge never
// invents a value for them.
const (
	SecretRepo2Key       = "repo2_s3_key"
	SecretRepo2KeySecret = "repo2_s3_key_secret"
)

// OperatorSecrets are secrets that only an operator can provide.
func (c *Cluster) OperatorSecrets() []string {
	var out []string
	if c.Backup.Repo2.Type == Repo2S3 {
		out = append(out, SecretRepo2Key, SecretRepo2KeySecret)
	}
	out = append(out, c.Monitoring.ReceiverSecrets()...)
	// A DR site's shared secrets come from the primary site (copied by the
	// controller), never generated.
	if c.IsStandbyCluster() {
		out = append(out, DRSharedSecrets...)
		if c.DRArchiveEnabled() {
			out = append(out, SecretDRSourceKey, SecretDRSourceKeySecret, SecretDRSourceCipher)
		}
	}
	return out
}

// Repo2Endpoint is host:port of repo2's S3 API.
func (c *Cluster) Repo2Endpoint() string {
	r := c.Backup.Repo2
	if r.Type == Repo2MinIO {
		if m := c.With(RoleMinIO); len(m) > 0 {
			return net.JoinHostPort(m[0].IP, strconv.Itoa(MinIOPort))
		}
	}
	return r.Endpoint
}

func (c *Cluster) repo2Defaults() {
	r := &c.Backup.Repo2
	if !r.Enabled() {
		return
	}
	setStr(&r.Bucket, "pgbackrest")
	setStr(&r.Region, "us-east-1")
	if r.Type == Repo2MinIO {
		setStr(&r.URIStyle, "path")
		setStr(&c.Images.MinIO, "pgforge/minio:RELEASE.2025-10-15T17-29-55Z")
	}
	setStr(&r.URIStyle, "host")
	setStr(&r.Path, "/"+c.Backup.Stanza)
	setInt(&r.RetentionFull, c.Backup.RetentionFull)
	setInt(&r.RetentionDiff, c.Backup.RetentionDiff)
}

var (
	bucketRE   = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	regionRE   = regexp.MustCompile(`^[a-z0-9-]{1,32}$`)
	repoPathRE = regexp.MustCompile(`^/[A-Za-z0-9._/-]*$`)
	hostPortRE = regexp.MustCompile(`^[A-Za-z0-9.-]+(:[0-9]{1,5})?$`)
)

func (c *Cluster) validateRepo2() []Finding {
	r := c.Backup.Repo2
	minio := c.With(RoleMinIO)
	var fs []Finding
	add := func(sev Severity, format string, a ...any) {
		fs = append(fs, Finding{sev, "backup.repo2", fmt.Sprintf(format, a...)})
	}
	if !r.Enabled() {
		if len(minio) > 0 {
			add(Blocker, "a server has the minio role but backup.repo2.type is not minio")
		}
		return fs
	}
	switch r.Type {
	case Repo2MinIO:
		if len(minio) != 1 {
			add(Blocker, "backup.repo2.type minio needs exactly one server with the minio role; got %d", len(minio))
		}
		if r.Endpoint != "" {
			add(Blocker, "endpoint is only for type s3; MinIO's endpoint is the minio server")
		}
		for _, s := range minio {
			switch {
			case s.Has(RoleDB):
				add(Blocker, "MinIO must not run on database node %q", s.Name)
			case s.Has(RoleRepo):
				add(Warning, "MinIO on the repository host %q protects against a damaged repo1 but not against losing that host; use a separate server or an external S3 store", s.Name)
			}
		}
	case Repo2S3:
		if len(minio) > 0 {
			add(Blocker, "the minio role is only for backup.repo2.type minio")
		}
		if r.Endpoint == "" || !hostPortRE.MatchString(r.Endpoint) || strings.Contains(r.Endpoint, "://") {
			add(Blocker, "type s3 needs endpoint as host or host:port (no scheme), got %q", r.Endpoint)
		}
	default:
		add(Blocker, "type must be %q or %q, got %q", Repo2MinIO, Repo2S3, r.Type)
		return fs
	}
	if len(c.With(RoleRepo)) == 0 {
		add(Blocker, "a second repository needs the first one: add a server with the repo role")
	}
	if !bucketRE.MatchString(r.Bucket) || strings.Contains(r.Bucket, "..") {
		add(Blocker, "invalid bucket name %q (3-63 lowercase letters, digits, '.' and '-')", r.Bucket)
	}
	if !regionRE.MatchString(r.Region) {
		add(Blocker, "invalid region %q", r.Region)
	}
	if r.URIStyle != "path" && r.URIStyle != "host" {
		add(Blocker, "uri_style must be path or host, got %q", r.URIStyle)
	}
	if !repoPathRE.MatchString(r.Path) || strings.Contains(r.Path, "..") {
		add(Blocker, "path must be an absolute path inside the bucket, got %q", r.Path)
	}
	if r.RetentionFull < 1 || r.RetentionFull > 999 {
		add(Blocker, "retention_full must be between 1 and 999")
	}
	if r.RetentionDiff < 1 || r.RetentionDiff > 999 {
		add(Blocker, "retention_diff must be between 1 and 999")
	}
	if r.Type == Repo2S3 {
		add(Info, "PGForge watches the disk of repo1 and of MinIO, not the quota of an external S3 store; watch it at the provider")
	}
	return fs
}
