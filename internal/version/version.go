// Package version holds build information, set with -ldflags at build time.
package version

// Version is the PGForge release, e.g. 1.0.0. Set via
// -ldflags "-X github.com/nos486/pgforge/internal/version.Version=1.0.0".
var Version = "0.1.0-dev"

// Commit is the git commit of the build.
var Commit = "unknown"
