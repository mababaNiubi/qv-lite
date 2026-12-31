package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"github.com/mababaNiubi/qv-lite/internal/server"
	"github.com/mababaNiubi/qv-lite/tsdb/disk"
)

const manifest = "backup.json"

type inventory map[string]string

// Source and destination belong to a trusted operator. Reject aliases into
// the source before creating the staging directory (including parent links).
func separate(src, dest string) error {
	real := func(path string) (string, error) {
		p, e := filepath.Abs(path)
		if e != nil {
			return "", e
		}
		return filepath.EvalSymlinks(p)
	}
	root, e := real(src)
	if e != nil {
		return e
	}
	parent, e := real(filepath.Dir(filepath.Clean(dest)))
	if e != nil {
		return e
	}
	for {
		if strings.EqualFold(parent, root) {
			return errors.New("destination inside source")
		}
		next := filepath.Dir(parent)
		if next == parent {
			return nil
		}
		parent = next
	}
}
func fileHash(src, dst string) (string, error) {
	in, e := os.Open(src)
	if e != nil {
		return "", e
	}
	defer in.Close()
	h := sha256.New()
	var w io.Writer = h
	var out *os.File
	if dst != "" {
		out, e = os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if e != nil {
			return "", e
		}
		w = io.MultiWriter(out, h)
	}
	_, e = io.Copy(w, in)
	if out != nil {
		e = errors.Join(e, out.Sync(), out.Close())
	}
	return hex.EncodeToString(h.Sum(nil)), e
}

// The manifest is outside the instance tree. Never treat manifest names as
// paths to create. Enumerate real entries and compare the entire inventory.
func inventoryTree(root, dest string) (inventory, error) {
	files := inventory{}
	var dirs []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, e error) error {
		if e != nil {
			return e
		}
		info, e := d.Info()
		if e != nil {
			return e
		}
		if !info.Mode().IsRegular() && !info.IsDir() {
			return fmt.Errorf("unsupported entry: %s", path)
		}
		name, e := filepath.Rel(root, path)
		if e != nil {
			return e
		}
		target := ""
		if dest != "" {
			target = filepath.Join(dest, name)
		}
		if info.IsDir() {
			files[filepath.ToSlash(name)] = "dir"
			if dest != "" {
				dirs = append(dirs, target)
				return os.Mkdir(target, 0700)
			}
			return nil
		}
		if name == "." {
			return errors.New("missing instance directory")
		}
		hash, e := fileHash(path, target)
		if e != nil {
			return e
		}
		files[filepath.ToSlash(name)] = hash
		return nil
	})
	if err != nil {
		return nil, err
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		if e := disk.SyncDir(dirs[i]); e != nil {
			return nil, e
		}
	}
	return files, nil
}
func backupStore(dir, dest string) error {
	if e := separate(dir, dest); e != nil {
		return e
	}
	return stage(dest, false, func(tmp string) error {
		files, e := inventoryTree(dir, filepath.Join(tmp, "instance"))
		if e != nil {
			return e
		}
		raw, e := json.Marshal(files)
		if e != nil {
			return e
		}
		if e = writeNew(filepath.Join(tmp, manifest), raw); e != nil {
			return e
		}
		return verifyBackup(tmp)
	})
}
func checkCopy(dir, target string) error {
	path := filepath.Join(dir, manifest)
	if st, e := os.Lstat(path); e != nil || !st.Mode().IsRegular() {
		return errors.New("invalid backup manifest")
	}
	raw, e := os.ReadFile(path)
	if e != nil {
		return e
	}
	var expected inventory
	if json.Unmarshal(raw, &expected) != nil || len(expected) == 0 {
		return errors.New("invalid backup manifest")
	}
	actual, e := inventoryTree(filepath.Join(dir, "instance"), target)
	if e != nil {
		return e
	}
	for _, name := range []string{"data/CATALOG", "client.json", "security.bin", "security.key"} {
		if len(actual[name]) != 64 {
			return errors.New("incomplete backup")
		}
	}
	if len(expected) != len(actual) {
		return errors.New("backup file count mismatch")
	}
	for name, v := range actual {
		if expected[name] != v {
			return fmt.Errorf("backup mismatch: %s", name)
		}
	}
	return nil
}
func verifyBackup(dir string) error { return checkCopy(dir, "") }
func restoreBackup(src, dest string) error {
	if e := separate(src, dest); e != nil {
		return e
	}
	return stage(dest, true, func(tmp string) (err error) {
		dir := filepath.Join(tmp, "instance")
		if err = checkCopy(src, dir); err != nil {
			return err
		}
		p, err := localapi.Load(filepath.Join(dir, "client.json"))
		if err != nil {
			return err
		}
		cfg, err := readConfig(dir)
		if err != nil {
			return err
		}
		store, err := openExisting(dir, cfg)
		if err != nil {
			return err
		}
		svc, err := server.Open(store, dir, p.DB, false)
		if err == nil {
			err = svc.ResetRestoredCredentials()
		}
		if err = errors.Join(err, store.Close()); err != nil {
			return err
		}
		if err = rotateCertificate(dir, p); err != nil {
			return err
		}
		return nil
	})
}
