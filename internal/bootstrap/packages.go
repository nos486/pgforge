package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/nos486/pgforge/internal/doctor"
	"github.com/nos486/pgforge/internal/sshx"
)

// The bundle carries a small dnf or apt repository for every supported
// distribution (scripts/fetch-packages.sh). A server without Docker, chrony
// and the other base tools gets them from there over SSH, so the first setup
// needs neither internet on the servers nor work by hand.

// Installable lists the packages PGForge adds for a failed check. It is empty
// for everything a person must decide: a Docker that is already there stays
// as it is, and nothing is ever removed.
func Installable(ch doctor.Check) []string {
	if ch.Status != doctor.Fail || !ch.AutoFix || len(ch.Remove) > 0 {
		return nil
	}
	if ch.ID == "docker.engine" && ch.Detail != doctor.DockerMissing && !slices.Equal(ch.Install, []string{"docker-compose-plugin"}) {
		return nil
	}
	return ch.Install
}

// Repo is the bundle's repository for a distribution ("" when it has none).
func Repo(dir string, o doctor.OS) string {
	if dir == "" {
		return ""
	}
	p, index := filepath.Join(dir, "deb", o.ID+o.Version), "Packages"
	if o.Family == "rpm" {
		p, index = filepath.Join(dir, "rpm", o.EL), "repodata"
	}
	if _, err := os.Stat(filepath.Join(p, index)); err != nil {
		return ""
	}
	return p
}

// streamer sends data to a command without holding it all in memory.
type streamer interface {
	Stream(ctx context.Context, cmd string, stdin io.Reader) (string, error)
}

// receiveRepo writes the files of sendRepo's stream. It needs only a shell
// and coreutils: a minimal installation has no tar.
const receiveRepo = `set -e
umask 022
d=/var/tmp/pgforge-packages
rm -rf "$d"; mkdir -p "$d"
while read -r size name; do
  mkdir -p "$d/$(dirname "$name")"
  head -c "$size" > "$d/$name"
done
`

const installRPM = `set -e
d=/var/tmp/pgforge-packages
trap 'rm -rf "$d"' EXIT
dnf install -y --disablerepo='*' --repofrompath="pgforge-bundle,file://$d" --setopt=pgforge-bundle.gpgcheck=0 --setopt=pgforge-bundle.module_hotfixes=1 %s >"$d/log" 2>&1 || { tail -n 15 "$d/log" >&2; exit 1; }
`

const installDEB = `set -e
d=/var/tmp/pgforge-packages
trap 'rm -rf "$d" /run/pgforge-bundle.list' EXIT
echo "deb [trusted=yes] file://$d ./" > /run/pgforge-bundle.list
set -- -o Dir::Etc::sourcelist=/run/pgforge-bundle.list -o Dir::Etc::sourceparts=- -o APT::Sandbox::User=root -o DPkg::Lock::Timeout=300
{ apt-get update "$@" -o APT::Get::List-Cleanup=0 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends "$@" %s; } >"$d/log" 2>&1 || { tail -n 15 "$d/log" >&2; exit 1; }
`

var packageName = regexp.MustCompile(`^[a-z0-9][a-z0-9+._-]*$`)

// installPackages copies the repository to the server and installs pkgs.
func installPackages(ctx context.Context, r sshx.Remote, repo string, family string, pkgs []string) error {
	for _, p := range pkgs {
		if !packageName.MatchString(p) {
			return fmt.Errorf("unexpected package name %q", p)
		}
	}
	st, ok := r.(streamer)
	if !ok {
		return errors.New("this connection cannot copy packages")
	}
	pr, pw := io.Pipe()
	go func() { pw.CloseWithError(sendRepo(pw, repo)) }()
	_, err := st.Stream(ctx, receiveRepo, pr)
	_ = pr.CloseWithError(io.ErrClosedPipe)
	if err != nil {
		return fmt.Errorf("copy the packages: %w", err)
	}
	script := installDEB
	if family == "rpm" {
		script = installRPM
	}
	script = fmt.Sprintf(script, strings.Join(pkgs, " "))
	if slices.ContainsFunc(pkgs, func(p string) bool { return strings.HasPrefix(p, "docker-") }) {
		script += "systemctl enable --now docker\n"
	}
	_, err = r.Run(ctx, script, nil)
	return err
}

func sendRepo(w io.Writer, repo string) error {
	return filepath.WalkDir(repo, func(p string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		rel, err := filepath.Rel(repo, p)
		if err != nil {
			return err
		}
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		defer f.Close()
		fi, err := f.Stat()
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "%d %s\n", fi.Size(), filepath.ToSlash(rel)); err != nil {
			return err
		}
		n, err := io.Copy(w, f)
		if err == nil && n != fi.Size() {
			err = fmt.Errorf("%s changed while it was copied", rel)
		}
		return err
	})
}
