package agent

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// A server that comes back after a major upgrade or a rollback went on without
// it has data that this cluster cannot use. Patroni refuses it forever, so a
// replacement moves it aside before Patroni starts.

// DataIdentity says which database cluster the data directory belongs to.
type DataIdentity struct {
	// SystemID is what every copy of one database cluster shares; pg_upgrade
	// gives a new one. 0 is unknown.
	SystemID uint64 `json:"system_id,string"`
	Major    int    `json:"major"` // 0: no data
	Bytes    int64  `json:"bytes,omitempty"`
}

// identity reads the data directory; PostgreSQL does not have to run.
func (u *Upgrade) identity() (d DataIdentity, err error) {
	if d.Major, err = u.dataMajor(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return d, err
	}
	// The identifier is the first field. After pg_upgrade --link the old data
	// has the file under another name, so PostgreSQL cannot start with it.
	for _, name := range []string{"pg_control", "pg_control.old"} {
		b, err := os.ReadFile(filepath.Join(u.B.path(pgDataHost), "global", name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return d, err
		}
		if len(b) >= 8 {
			d.SystemID = binary.NativeEndian.Uint64(b)
		}
		break
	}
	return d, nil
}

// OtherDataRequest names the cluster that a server joins, as its primary has it.
type OtherDataRequest struct {
	DataIdentity
	// Check looks only, and changes nothing.
	Check bool `json:"check,omitempty"`
}

// OtherDataResult is what became of the data of another cluster.
type OtherDataResult struct {
	Other  bool   `json:"other"`
	Detail string `json:"detail,omitempty"`
}

// OtherData moves data that does not belong to the given cluster aside. Data of
// this cluster, and a copy of it that is not complete, stay. down stops the
// containers that have the directory open.
func (u *Upgrade) OtherData(ctx context.Context, q OtherDataRequest, down func(context.Context) error) (*OtherDataResult, error) {
	if q.SystemID == 0 || q.Major < 13 || q.Major > 99 {
		return nil, errors.New("the cluster of this server is not known")
	}
	d, err := u.identity()
	if err != nil {
		return nil, err
	}
	if (d.SystemID == 0 || d.SystemID == q.SystemID) && (d.Major == 0 || d.Major == q.Major) {
		return &OtherDataResult{}, nil
	}
	if r := u.Status(); r != nil && r.Status == PITRRunning {
		return nil, ErrUpgradeBusy
	}
	what := fmt.Sprintf("PostgreSQL %d data of another database cluster (system ID %d; this cluster has %d)", d.Major, d.SystemID, q.SystemID)
	// 0 answers, 1 starts or stops; no container that runs is an error of docker.
	out, err := u.B.X.Exec(ctx, "docker", "exec", "-u", "postgres", "postgres", "sh", "-c", "pg_isready -q; echo $?")
	if s := strings.TrimSpace(out); err == nil && (s == "0" || s == "1") {
		return nil, fmt.Errorf("PostgreSQL runs on this server with %s. PGForge does not stop it: make sure that this is the right server, stop PostgreSQL there, and try again", what)
	}
	fsu, err := u.B.statfs(u.B.path(pgDataParentHost))
	if err != nil {
		return nil, fmt.Errorf("could not read the free disk space: %w", err)
	}
	cur := u.B.path(pgDataHost)
	if need := q.Bytes + q.Bytes/10; int64(fsu.AvailBytes) < need {
		return nil, fmt.Errorf("this server has %s, and no room for a new copy next to it: it needs %s and %s is free. The old data may hold rows that exist nowhere else, so PGForge does not delete it: free disk space, or move %s to another disk by hand",
			what, sizeText(need), sizeText(int64(fsu.AvailBytes)), cur)
	}
	if q.Check {
		return &OtherDataResult{Other: true, Detail: "it has " + what + ", which is moved aside before the new copy"}, nil
	}
	ctx, cancel := whole(ctx)
	defer cancel()
	if err := down(ctx); err != nil {
		return nil, err
	}
	old := u.B.path(filepath.Join(pgDataParentHost, "pgdata.pg"+strconv.Itoa(d.Major)))
	if err := u.clearAside(d.Major); err != nil {
		return nil, err
	}
	if err := os.Rename(cur, old); err != nil {
		return nil, err
	}
	return &OtherDataResult{Other: true, Detail: "moved " + what + " to " + old + "; delete it by hand when it is not needed"}, u.emptyData()
}

// DataIdentity says which database cluster the server's data belongs to, and
// how large it is.
func (c *Client) DataIdentity(ctx context.Context) (*DataIdentity, error) {
	var out DataIdentity
	return &out, c.do(ctx, http.MethodGet, "/v1/postgres/data", nil, &out)
}

// OtherData moves data aside that does not belong to the given cluster.
func (c *Client) OtherData(ctx context.Context, q OtherDataRequest) (*OtherDataResult, error) {
	var out OtherDataResult
	return &out, c.do(ctx, http.MethodPost, "/v1/postgres/other-data", q, &out)
}
