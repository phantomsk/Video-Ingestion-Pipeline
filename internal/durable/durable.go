// Package durable writes files so they survive a crash at any instant.
//
// A crash (kill -9, power loss) can stop a process between any two system
// calls. Writing a file in place can leave it empty or half-written, so every
// write here goes to a temporary file first, is flushed to disk, and is then
// renamed over the target. A rename is atomic: after a crash the target holds
// either the old contents or the new ones, never a mix. The directory is
// flushed too, because the rename itself lives in the directory's data.
//
// On macOS, (*os.File).Sync issues F_FULLFSYNC, so data reaches the disk and
// not just the drive's cache. That is slower than Linux's fsync but correct.
package durable

import (
	"fmt"
	"os"
	"path/filepath"
)

// Steps of WriteFile, in order, as passed to a StepHook.
const (
	StepWrite   = "write"    // temporary file written, not yet flushed
	StepSync    = "sync"     // temporary file flushed
	StepRename  = "rename"   // renamed over the target
	StepSyncDir = "sync-dir" // directory flushed; the write is durable
)

// StepHook is called after each step of a write. If it returns an error the
// write stops there, as if the process had crashed. Tests use it to check
// that callers survive a crash between any two steps; production passes nil.
type StepHook func(step string) error

// WriteFile atomically replaces path with data and flushes it to disk.
func WriteFile(path string, data []byte) error {
	return WriteFileSteps(path, data, nil)
}

// WriteFileSteps is WriteFile with a hook after each step.
func WriteFileSteps(path string, data []byte, hook StepHook) error {
	step := func(name string) error {
		if hook == nil {
			return nil
		}
		return hook(name)
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return fmt.Errorf("write %s: %w", tmp, err)
	}
	if err := step(StepWrite); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync %s: %w", tmp, err)
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := step(StepSync); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if err := step(StepRename); err != nil {
		return err
	}
	if err := SyncDir(filepath.Dir(path)); err != nil {
		return err
	}
	return step(StepSyncDir)
}

// SyncDir flushes a directory, making renames, creations, and deletions in it
// durable.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return fmt.Errorf("sync dir %s: %w", dir, err)
	}
	return d.Close()
}

// SyncFile flushes a file that was written elsewhere.
func SyncFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync %s: %w", path, err)
	}
	return f.Close()
}
