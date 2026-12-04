package durable

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

var errCrash = errors.New("simulated crash")

func TestWriteFileReplaces(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	for _, want := range []string{"one", "two"} {
		if err := WriteFile(path, []byte(want)); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(path)
		if err != nil || string(got) != want {
			t.Fatalf("read %q, %v; want %q", got, err, want)
		}
	}
	if _, err := os.Stat(path + ".tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("temporary file left behind: %v", err)
	}
}

// After a crash at any step the target holds the old or the new contents in
// full, never anything else.
func TestWriteFileCrashLeavesOldOrNew(t *testing.T) {
	for _, crashAt := range []string{StepWrite, StepSync, StepRename, StepSyncDir} {
		t.Run(crashAt, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "f")
			if err := WriteFile(path, []byte("old")); err != nil {
				t.Fatal(err)
			}
			err := WriteFileSteps(path, []byte("new"), func(step string) error {
				if step == crashAt {
					return errCrash
				}
				return nil
			})
			if !errors.Is(err, errCrash) {
				t.Fatalf("err = %v, want the simulated crash", err)
			}
			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != "old" && string(got) != "new" {
				t.Errorf("after crash at %s the file holds %q", crashAt, got)
			}
			// A later write still succeeds over any leftover temporary file.
			if err := WriteFile(path, []byte("later")); err != nil {
				t.Fatal(err)
			}
		})
	}
}
