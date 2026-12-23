package agent

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
)

// Terabytes take many minutes to delete on spinning disks, longer than the
// controller waits for an answer, and a deletion that ends half way leaves
// something that looks like a database. So data to remove is moved aside at
// once, on the same filesystem, and deleted in the background. An agent that
// restarts goes on with it.

const trashName = ".pgforge-removed"

// emptyDir moves everything in dir out of the way and deletes it in the
// background. dir stays, and so do the mount points below it, which are
// emptied too.
func emptyDir(dir string, log *slog.Logger) error {
	ents, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	trash := filepath.Join(dir, trashName)
	var errs []error
	for _, e := range ents {
		if e.Name() == trashName || e.Name() == "lost+found" {
			continue
		}
		if err := os.MkdirAll(trash, 0o700); err != nil {
			return err
		}
		from := filepath.Join(dir, e.Name())
		err := os.Rename(from, filepath.Join(trash, strconv.FormatInt(time.Now().UnixNano(), 36)+"-"+e.Name()))
		if errors.Is(err, syscall.EBUSY) && e.IsDir() { // a disk of its own
			err = emptyDir(from, log)
		}
		errs = append(errs, err)
	}
	go deleteTrash(dir, log)
	return errors.Join(errs...)
}

func deleteTrash(dir string, log *slog.Logger) {
	trash := filepath.Join(dir, trashName)
	if _, err := os.Stat(trash); err != nil {
		return
	}
	if err := os.RemoveAll(trash); err != nil && log != nil {
		log.Warn("could not delete removed data", "dir", trash, "err", err)
	}
}

// ResumeTrash deletes what an earlier run of the agent moved aside.
func (o *Ops) ResumeTrash() {
	for _, dir := range dataDirs {
		dir = filepath.Join(o.Root, dir)
		subs, _ := filepath.Glob(filepath.Join(dir, "*", trashName))
		for _, d := range append(subs, filepath.Join(dir, trashName)) {
			go deleteTrash(filepath.Dir(d), o.Log)
		}
	}
}
