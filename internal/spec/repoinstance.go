package spec

import "regexp"

var instanceNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)

// RepoInstance is the name of this cluster's own pgBackRest instance on the
// repository host, or "" for the host's only one (backup.own_instance).
func (c *Cluster) RepoInstance() string {
	if !c.Backup.OwnInstance {
		return ""
	}
	return c.Name
}

// RepoProject is the compose project, container and directory name under
// /app of a pgBackRest instance on a repository host.
func RepoProject(instance string) string {
	if instance == "" {
		return "pgbackrest"
	}
	return "pgbackrest-repo-" + instance
}

// RepoProject is the cluster's project on its repository host.
func (c *Cluster) RepoProject() string { return RepoProject(c.RepoInstance()) }

// RepoDir is the cluster's directory on its repository host.
func (c *Cluster) RepoDir() string { return "/app/" + c.RepoProject() }
