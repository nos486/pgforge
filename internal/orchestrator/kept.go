package orchestrator

import (
	"strings"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// After a major upgrade one replica is kept, stopped, on the data of the old
// major until a person finalizes: it is the way back. Its files are those of
// the old major. A change of the cluster in that time writes everything else
// to that server, but never the files of PostgreSQL there, and never starts
// it: the new major on the old data does not run, and the way back would have
// the wrong files. Finalize and the rollback write them all.

const keptDetail = "PostgreSQL is stopped there on the previous major until the upgrade is finalized or rolled back: its PostgreSQL files stay as they are"

// PostgresFile reports whether the file belongs to the PostgreSQL project.
// Certificates are not rendered files, and are the same for every major.
func PostgresFile(path string) bool { return strings.HasPrefix(path, "/app/postgres/") }

// WithoutPostgres leaves out the files of the PostgreSQL project.
func WithoutPostgres(files []render.File) []render.File {
	var out []render.File
	for _, f := range files {
		if !PostgresFile(f.Path) {
			out = append(out, f)
		}
	}
	return out
}

// render renders the files of every server that this rollout may write.
func (r *Rollout) render(c *spec.Cluster) (map[string][]render.File, error) {
	files, err := render.Cluster(c)
	if err == nil && r.Kept != "" {
		files[r.Kept] = WithoutPostgres(files[r.Kept])
	}
	return files, err
}
