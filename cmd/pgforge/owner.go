package main

import (
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
)

// keepOwner is for commands that root runs on the controller host. The
// controller runs as its own user and must be able to read what they leave
// in its state directory. The returned function gives everything under dir
// to the owner that dir (or its parent, when dir does not exist yet) has now.
func keepOwner(dir string) func() {
	if os.Geteuid() != 0 {
		return func() {}
	}
	fi, err := os.Stat(dir)
	if err != nil {
		fi, err = os.Stat(filepath.Dir(filepath.Clean(dir)))
	}
	if err != nil {
		return func() {}
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || st.Uid == 0 {
		return func() {}
	}
	return func() { giveTree(dir, int(st.Uid), int(st.Gid), os.Lchown) }
}

// giveTree chowns the files under dir that belong to someone else.
func giveTree(dir string, uid, gid int, chown func(string, int, int) error) {
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if fi, err := d.Info(); err == nil {
			if st, ok := fi.Sys().(*syscall.Stat_t); ok && (int(st.Uid) != uid || int(st.Gid) != gid) {
				_ = chown(p, uid, gid)
			}
		}
		return nil
	})
}
