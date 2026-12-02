package source

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadLibrary(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"seg_002.ts", "seg_000.ts", "seg_001.ts", "notes.txt"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	lib, err := LoadLibrary(dir)
	if err != nil {
		t.Fatal(err)
	}
	if lib.Len() != 3 {
		t.Fatalf("Len = %d, want 3 (.ts files only)", lib.Len())
	}
	for i, want := range []string{"seg_000.ts", "seg_001.ts", "seg_002.ts"} {
		if string(lib.segments[i]) != want {
			t.Errorf("segment %d = %q, want %q (name order)", i, lib.segments[i], want)
		}
	}
}

func TestLoadLibraryErrors(t *testing.T) {
	if _, err := LoadLibrary(t.TempDir()); err == nil {
		t.Error("empty directory: want error")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "empty.ts"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadLibrary(dir); err == nil {
		t.Error("empty segment file: want error")
	}
}

func TestSyntheticSchedule(t *testing.T) {
	const dur = 40 * time.Millisecond
	lib := NewLibrary([]byte("a"), []byte("b"), []byte("c"))
	cam, err := NewSynthetic(lib, "cam-0001", dur, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var prev Recorded
	for i := range 5 {
		rec, err := cam.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if now := time.Now(); now.Before(rec.StartTime.Add(dur)) {
			t.Errorf("segment %d returned at %v, before it finished at %v", i, now, rec.StartTime.Add(dur))
		}
		if rec.Duration != dur {
			t.Errorf("segment %d duration = %v", i, rec.Duration)
		}
		if i > 0 && rec.StartTime.Sub(prev.StartTime) != dur {
			t.Errorf("segment %d starts %v after the previous one, want exactly %v", i, rec.StartTime.Sub(prev.StartTime), dur)
		}
		if want := lib.segments[(cam.offset+i)%3]; string(rec.Data) != string(want) {
			t.Errorf("segment %d data = %q, want %q (library order from offset)", i, rec.Data, want)
		}
		prev = rec
	}
}

func TestSyntheticPhase(t *testing.T) {
	const dur = 4 * time.Second
	lib := NewLibrary([]byte("a"))
	now := time.Date(2026, 12, 2, 12, 0, 1, 0, time.UTC)

	a1, _ := NewSynthetic(lib, "cam-0001", dur, now)
	a2, _ := NewSynthetic(lib, "cam-0001", dur, now.Add(time.Hour))
	if a1.start.Sub(a1.start.Truncate(dur)) != a2.start.Sub(a2.start.Truncate(dur)) {
		t.Error("the same camera must keep its phase across restarts")
	}
	if !a1.start.After(now) || a1.start.Sub(now) > dur {
		t.Errorf("start %v must be within (now, now+%v]", a1.start, dur)
	}

	phases := map[time.Duration]bool{}
	for i := range 50 {
		c, _ := NewSynthetic(lib, fmt.Sprintf("cam-%04d", i), dur, now)
		phases[c.start.Sub(c.start.Truncate(dur))] = true
	}
	if len(phases) < 40 {
		t.Errorf("50 cameras share only %d distinct phases; uploads would arrive in bursts", len(phases))
	}
}

func TestSyntheticCatchesUpWhenBehind(t *testing.T) {
	// Created a second "ago": about 25 segments are already overdue.
	cam, _ := NewSynthetic(NewLibrary([]byte("a")), "cam-0001", 40*time.Millisecond, time.Now().Add(-time.Second))
	start := time.Now()
	for range 10 {
		if _, err := cam.Next(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Errorf("overdue segments took %v; want them returned immediately", elapsed)
	}
}

func TestSyntheticHonorsCancel(t *testing.T) {
	cam, _ := NewSynthetic(NewLibrary([]byte("a")), "cam-0001", time.Hour, time.Now())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := cam.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want DeadlineExceeded", err)
	}
}

func TestNewSyntheticValidates(t *testing.T) {
	if _, err := NewSynthetic(NewLibrary(), "cam", time.Second, time.Now()); err == nil {
		t.Error("empty library: want error")
	}
	if _, err := NewSynthetic(NewLibrary([]byte("a")), "cam", 0, time.Now()); err == nil {
		t.Error("zero duration: want error")
	}
}
