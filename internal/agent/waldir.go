package agent

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Where pg_wal is. The WAL has a mount of its own (/app/postgres/data/wal), and
// pg_wal in the data directory is a link to a directory on it. Servers made
// by an older PGForge can have a plain directory instead, or a link to the mount
// point itself.

// walMountContainer is where the postgres container sees walDir.
const walMountContainer = "/var/lib/postgresql/wal"

// WALLocation says where a node keeps its WAL.
type WALLocation struct {
	// Dir is the directory on the host.
	Dir string `json:"dir"`
	// InData: pg_wal is inside the data directory, not on the WAL mount.
	InData bool `json:"in_data"`
	// OtherDisk: the WAL mount is a different filesystem than the data
	// directory, so InData puts the WAL on the wrong disk.
	OtherDisk bool `json:"other_disk"`
}

// locateWAL finds pg_wal of the node under root.
func locateWAL(root string) WALLocation {
	data := filepath.Join(root, pgDataHost)
	loc := WALLocation{Dir: "/" + walDir}
	path := filepath.Join(data, "pg_wal")
	if link, err := os.Readlink(path); err == nil {
		if rel, ok := strings.CutPrefix(link, walMountContainer+"/"); ok {
			loc.Dir = filepath.Join("/", walDir, rel)
		}
	} else if fi, err := os.Lstat(path); err == nil && fi.IsDir() {
		loc.Dir, loc.InData = pgDataHost+"/pg_wal", true
	}
	var a, b syscall.Stat_t
	if syscall.Stat(data, &a) == nil && syscall.Stat(filepath.Join(root, walDir), &b) == nil {
		loc.OtherDisk = a.Dev != b.Dev
	}
	return loc
}

// walFS is the space of the filesystem that really holds pg_wal.
func walFS(root string, statfs func(string) (FSUsage, error)) (FSUsage, error) {
	loc := locateWAL(root)
	u, err := statfs(filepath.Join(root, loc.Dir))
	u.Path = loc.Dir
	return u, err
}

func (l WALLocation) finding() (WALFinding, bool) {
	switch {
	case !l.InData:
		return WALFinding{}, false
	case l.OtherDisk:
		return WALFinding{"warning", "WAL is on the data disk",
			fmt.Sprintf("pg_wal is in %s, and the WAL disk is not used", l.Dir),
			"Move it with \"Move WAL to its disk\". The server restarts, so on the primary switch over first."}, true
	}
	return WALFinding{"info", "WAL is inside the data directory",
		"it is on the same disk as the WAL directory, so nothing changes until /" + walDir + " gets a disk of its own",
		"Before you give WAL its own disk, use \"Move WAL to its disk\"."}, true
}

// walTarget picks the directory on the WAL mount for the data of this node,
// as clone_replica.sh does: the one pg_wal links to, or a free one.
func walTarget(root string, major int) string {
	link, _ := os.Readlink(filepath.Join(root, pgDataHost, "pg_wal"))
	if strings.HasPrefix(link, walMountContainer+"/") {
		return link
	}
	name := "pg" + strconv.Itoa(major)
	for n := 2; ; n++ {
		if e, _ := os.ReadDir(filepath.Join(root, walDir, name)); len(e) == 0 {
			return walMountContainer + "/" + name
		}
		name = fmt.Sprintf("pg%d-%d", major, n)
	}
}

// removeRootWAL deletes the WAL that lies on the mount point itself.
func removeRootWAL(root string) int {
	dir := filepath.Join(root, walDir)
	entries, _ := os.ReadDir(dir)
	n := 0
	for _, e := range entries {
		if oldWALRE.MatchString(e.Name()) || e.IsDir() && (e.Name() == "archive_status" || e.Name() == "summaries") {
			if os.RemoveAll(filepath.Join(dir, e.Name())) == nil {
				n++
			}
		}
	}
	return n
}

// WALMoveRequest moves pg_wal of a stopped node to the WAL mount.
type WALMoveRequest struct {
	Image   string `json:"image"`
	PGMajor int    `json:"pg_major"`
}

// walMoveScript copies pg_wal and puts the link in its place. An interrupted run can
// be repeated: until the link exists, pg_wal or pg_wal.moved is complete.
const walMoveScript = `
cd "$D"
if [ ! -e pg_wal ] && [ -d pg_wal.moved ]; then mv pg_wal.moved pg_wal; fi
if [ ! -L pg_wal ]; then
  rm -rf "$T" "$T.new"
  mkdir "$T.new"
  cp -a pg_wal/. "$T.new/"
  sync
  mv "$T.new" "$T"
  mv pg_wal pg_wal.moved
  ln -s "$T" pg_wal
  sync
fi
rm -rf pg_wal.moved
du -sh "$T" | cut -f1
`

// StartWALMove moves pg_wal onto the WAL mount; RestoreStatus follows it.
func (p *PITR) StartWALMove(ctx context.Context, req WALMoveRequest) (*PITRRun, error) {
	if !imageRefRE.MatchString(req.Image) {
		return nil, fmt.Errorf("invalid image %q", req.Image)
	}
	if req.PGMajor < 13 || req.PGMajor > 99 {
		return nil, fmt.Errorf("invalid PostgreSQL major %d", req.PGMajor)
	}
	if err := p.postgresStopped(ctx); err != nil {
		return nil, fmt.Errorf("stop PostgreSQL first: %w", err)
	}
	run := &PITRRun{Kind: "wal-move", Status: PITRRunning, Started: time.Now().UTC()}
	if err := p.begin(&p.restore, run, nil); err != nil {
		return nil, err
	}
	started := copyRun(run)
	go func() {
		defer working("move of pg_wal to the WAL disk")()
		log, err := p.moveWAL(context.Background(), req)
		p.finish(run, PITRDone, log, err)
	}()
	return started, nil
}

func (p *PITR) moveWAL(ctx context.Context, req WALMoveRequest) (string, error) {
	src := p.B.path(pgDataHost + "/pg_wal")
	if link, err := os.Readlink(src); err == nil {
		return "", errors.New("pg_wal is already a link to " + link)
	}
	if loc := locateWAL(p.B.Root); loc.InData {
		var need int64
		_ = filepath.WalkDir(src, func(_ string, d os.DirEntry, err error) error {
			if err == nil {
				if fi, err := d.Info(); err == nil && fi.Mode().IsRegular() {
					need += fi.Size()
				}
			}
			return nil
		})
		u, err := p.B.statfs(p.B.path(pgWALHost))
		if err != nil {
			return "", fmt.Errorf("could not read the free space of the WAL disk: %w", err)
		}
		if int64(u.AvailBytes) < need+need/10 {
			return "", fmt.Errorf("the WAL disk has %s free and pg_wal holds %s", sizeText(int64(u.AvailBytes)), sizeText(need))
		}
	}
	target := walTarget(p.B.Root, req.PGMajor)
	out, err := p.B.X.Exec(ctx, "docker", "run", "--rm", "--network", "none", "--user", "999:999", "--entrypoint", "sh",
		"-v", pgDataHost+":/var/lib/postgresql/data/pgdata", "-v", pgWALHost+":"+walMountContainer,
		"-e", "D=/var/lib/postgresql/data/pgdata", "-e", "T="+target, req.Image, "-ec", walMoveScript)
	if err != nil {
		msg := strings.TrimSpace(tail(out, 1000))
		return msg, errors.New("pg_wal could not be moved: " + tail(err.Error(), 400))
	}
	return "pg_wal (" + strings.TrimSpace(out) + ") is now in " + target, nil
}
