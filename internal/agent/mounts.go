package agent

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"gopkg.in/yaml.v3"
)

// makeMounts makes the data directories under /app that a project's containers
// mount and that do not exist yet, with the user of the container as owner. The
// setup makes them for the roles a server has at that time; a role that comes
// later, such as MinIO on the backup server, would otherwise get a directory
// from Docker that belongs to root. PostgreSQL and etcd are left out: when their
// data is missing, they must not start with an empty directory.
func (o *Ops) makeMounts(project string) error {
	if project == "postgres" || project == "etcd" {
		return nil
	}
	b, err := os.ReadFile(filepath.Join(o.Root, "/app", project, "docker-compose.yml"))
	if err != nil {
		return nil // docker compose says it better
	}
	var f struct {
		Services map[string]struct {
			User    string      `yaml:"user"`
			Volumes []yaml.Node `yaml:"volumes"`
		} `yaml:"services"`
	}
	if yaml.Unmarshal(b, &f) != nil {
		return nil
	}
	for _, s := range f.Services {
		u, g, _ := strings.Cut(s.User, ":")
		uid, err1 := strconv.Atoi(u)
		gid, err2 := strconv.Atoi(g)
		if err1 != nil || err2 != nil {
			continue
		}
		for _, v := range s.Volumes {
			src, rest, _ := strings.Cut(v.Value, ":")
			if strings.HasPrefix(src, "./") {
				src = "/app/" + project + src[1:]
			}
			if v.Kind != yaml.ScalarNode || !strings.HasPrefix(src, "/app/"+project+"/") || filepath.Clean(src) != src || strings.HasSuffix(rest, ":ro") {
				continue
			}
			dir := filepath.Join(o.Root, src)
			fi, err := os.Lstat(dir)
			switch {
			case os.IsNotExist(err):
				if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
					return err
				}
				if err := os.Mkdir(dir, 0o750); err != nil {
					return err
				}
			case err != nil || !fi.IsDir() || !emptyOfRoot(dir, fi):
				continue
			}
			if err := os.Chown(dir, uid, gid); err != nil {
				return err
			}
		}
	}
	return nil
}

// emptyOfRoot reports whether a directory is one that Docker made for a mount:
// empty and owned by root.
func emptyOfRoot(dir string, fi os.FileInfo) bool {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || st.Uid != 0 {
		return false
	}
	l, err := os.ReadDir(dir)
	return err == nil && len(l) == 0
}
