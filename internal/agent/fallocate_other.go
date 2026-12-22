//go:build !linux

package agent

import (
	"errors"
	"os"
)

// The agent runs on Linux; the pgforge program also builds bundles on a Mac.
func fallocate(*os.File, int64) error { return errors.ErrUnsupported }
