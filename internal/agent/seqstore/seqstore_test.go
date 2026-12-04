package seqstore

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/phantomsk/video-ingestion-pipeline/internal/durable"
)

var errCrash = errors.New("simulated crash")

func TestNewCameraStartsAtZero(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "next_seq"))
	if err != nil {
		t.Fatal(err)
	}
	for want := range uint64(3) {
		got, err := s.Reserve()
		if err != nil || got != want {
			t.Fatalf("Reserve = %d, %v; want %d", got, err, want)
		}
	}
}

func TestCounterSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "next_seq")
	s, _ := Open(path)
	for range 5 {
		if _, err := s.Reserve(); err != nil {
			t.Fatal(err)
		}
	}
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := s2.Reserve(); got != 5 {
		t.Errorf("after restart Reserve = %d, want 5", got)
	}
}

// Simulates a crash after every step of every save, restarting each time, and
// checks that no number is ever handed out twice.
func TestCrashAtAnyStepNeverReusesANumber(t *testing.T) {
	path := filepath.Join(t.TempDir(), "next_seq")
	handed := map[uint64]bool{}
	steps := []string{durable.StepWrite, durable.StepSync, durable.StepRename, durable.StepSyncDir}
	for round := range 20 {
		for _, crashAt := range steps {
			s, err := Open(path)
			if err != nil {
				t.Fatalf("round %d: reopen: %v", round, err)
			}
			// A few clean reservations, then one that crashes.
			for range round % 3 {
				n, err := s.Reserve()
				if err != nil {
					t.Fatal(err)
				}
				if handed[n] {
					t.Fatalf("seq %d handed out twice", n)
				}
				handed[n] = true
			}
			s.hook = func(step string) error {
				if step == crashAt {
					return errCrash
				}
				return nil
			}
			if n, err := s.Reserve(); !errors.Is(err, errCrash) {
				t.Fatalf("Reserve during crash = %d, %v", n, err)
			}
		}
	}
	if len(handed) == 0 {
		t.Fatal("test handed out no numbers")
	}
}

func TestRaise(t *testing.T) {
	path := filepath.Join(t.TempDir(), "next_seq")
	s, _ := Open(path)
	if err := s.Raise(40); err != nil {
		t.Fatal(err)
	}
	if err := s.Raise(10); err != nil { // never lowers
		t.Fatal(err)
	}
	s2, _ := Open(path)
	if got := s2.Next(); got != 40 {
		t.Errorf("Next after Raise(40), Raise(10), restart = %d, want 40", got)
	}
}

func TestCorruptFileIsAnError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "next_seq")
	if err := os.WriteFile(path, []byte("12x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path); err == nil {
		t.Error("Open accepted a corrupt counter file")
	}
}
