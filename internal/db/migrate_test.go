package db

import (
	"strings"
	"testing"
	"testing/fstest"

	"github.com/phantomsk/video-ingestion-pipeline/migrations"
)

func TestLoadMigrationsSortsByVersion(t *testing.T) {
	fsys := fstest.MapFS{
		"0010_later.sql":  {Data: []byte("SELECT 10")},
		"0002_second.sql": {Data: []byte("SELECT 2")},
		"0001_first.sql":  {Data: []byte("SELECT 1")},
		"README.md":       {Data: []byte("ignored")},
	}
	got, err := LoadMigrations(fsys)
	if err != nil {
		t.Fatal(err)
	}
	var versions []int
	for _, m := range got {
		versions = append(versions, m.Version)
	}
	if want := []int{1, 2, 10}; !equal(versions, want) {
		t.Errorf("versions = %v, want %v", versions, want)
	}
}

func TestLoadMigrationsRejectsBadNames(t *testing.T) {
	tests := map[string]fstest.MapFS{
		"no number":     {"first.sql": {}},
		"no separator":  {"0001.sql": {}},
		"zero version":  {"0000_zero.sql": {}},
		"duplicate ver": {"0001_a.sql": {}, "1_b.sql": {}},
	}
	for name, fsys := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := LoadMigrations(fsys); err == nil {
				t.Error("want error, got nil")
			}
		})
	}
}

// The embedded migrations must always load; a bad file name would otherwise
// only fail when a gateway starts.
func TestEmbeddedMigrationsLoad(t *testing.T) {
	migs, err := LoadMigrations(migrations.FS)
	if err != nil {
		t.Fatal(err)
	}
	if len(migs) == 0 || migs[0].Version != 1 || !strings.Contains(migs[0].SQL, "CREATE TABLE segments") {
		t.Fatalf("unexpected first migration: %+v", migs)
	}
}

func equal(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
