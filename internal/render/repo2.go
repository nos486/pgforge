package render

import (
	"fmt"
	"net"
	"strconv"

	"github.com/nos486/pgforge/internal/spec"
)

// UIDMinIO runs MinIO (backup.repo2.type minio).
const UIDMinIO = 1006

// MinIO paths on the server with the minio role (plan §4.1).
const (
	MinIODir      = "/app/minio"
	MinIOCertsDir = "/app/minio/config/certs"
)

// Repo2Host and Repo2Port split repo2's S3 endpoint for pgBackRest
// (repo2-s3-endpoint takes the host, repo2-storage-port the port).
func (d data) Repo2Host() string {
	h, _ := splitEndpoint(d.C.Repo2Endpoint())
	return h
}

// Repo2Port is the S3 API port of repo2 (443 when the endpoint has none).
func (d data) Repo2Port() int {
	_, p := splitEndpoint(d.C.Repo2Endpoint())
	return p
}

// Repo2Cipher is the passphrase secret of repo2; each repository has its own.
func (d data) Repo2Cipher() string { return Secret("pgbackrest_cipher_repo2") }

// MinIOPort is MinIO's S3 API port.
func (d data) MinIOPort() int { return spec.MinIOPort }

func splitEndpoint(ep string) (string, int) {
	h, p, err := net.SplitHostPort(ep)
	if err != nil {
		return ep, 443
	}
	n, err := strconv.Atoi(p)
	if err != nil {
		return h, 443
	}
	return h, n
}

// repo2Files renders MinIO on the server with the minio role. The
// pgBackRest options of repo2 are part of pgbackrest.conf on the database
// nodes and the repository host (template pgbackrest-repo2).
func repo2Files(d data) ([]File, error) {
	r := d.C.Backup.Repo2
	if r.Type != spec.Repo2MinIO || !d.S.Has(spec.RoleMinIO) {
		return nil, nil
	}
	if d.Repo.IP == "" {
		return nil, fmt.Errorf("render: backup.repo2 needs a repository host")
	}
	env, err := execute("minio.env.tmpl", d)
	if err != nil {
		return nil, err
	}
	comp, err := execute("minio-compose.yml.tmpl", d)
	if err != nil {
		return nil, err
	}
	return []File{
		{Path: MinIODir + "/docker-compose.yml", Mode: 0o640, Content: comp},
		// Holds MinIO's root password after secret substitution.
		{Path: MinIODir + "/.env", Mode: 0o600, Content: env},
	}, nil
}
