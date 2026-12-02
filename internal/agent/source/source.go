// Package source produces recorded video segments for an agent to upload.
//
// A Source behaves like a camera: Next blocks until the next segment has
// finished recording, then returns it. Real cameras (an RTSP source, batch
// B3) and synthetic ones share this interface, so everything downstream runs
// the same code either way.
package source

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

// Recorded is one finished segment.
type Recorded struct {
	StartTime time.Time
	Duration  time.Duration
	Data      []byte
}

// Source yields segments in recording order.
type Source interface {
	// Next blocks until the next segment is finished. It returns ctx.Err()
	// when ctx is done.
	Next(ctx context.Context) (Recorded, error)
}

// Library is a set of pre-cut segments, loaded once and shared read-only by
// every synthetic camera in the process.
type Library struct {
	segments [][]byte
}

// LoadLibrary reads every .ts file in dir, in name order.
func LoadLibrary(dir string) (*Library, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.ts"))
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("no .ts segments in %s (run make testsegments)", dir)
	}
	sort.Strings(paths)
	lib := &Library{}
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		if len(b) == 0 || len(b) > segment.MaxObjectSize {
			return nil, fmt.Errorf("%s: size %d outside [1, %d]", p, len(b), segment.MaxObjectSize)
		}
		lib.segments = append(lib.segments, b)
	}
	return lib, nil
}

// NewLibrary builds a Library from in-memory segments, for tests.
func NewLibrary(segments ...[]byte) *Library { return &Library{segments: segments} }

// Len is the number of segments.
func (l *Library) Len() int { return len(l.segments) }

// Synthetic is a fake camera that replays a Library in a loop on a fixed
// schedule. The schedule is open-loop: segment i finishes at
// start + (i+1)*duration no matter how long uploads take, like a real camera.
// If the caller falls behind, overdue segments are returned immediately.
type Synthetic struct {
	lib      *Library
	duration time.Duration
	start    time.Time
	offset   int
	i        int
}

// NewSynthetic returns a camera that begins recording at the next schedule
// point after now. The phase within a segment and the starting position in
// the library both derive from cameraID, so a fleet's cameras don't all
// finish segments at the same instant, and a restarted camera keeps its phase.
func NewSynthetic(lib *Library, cameraID string, duration time.Duration, now time.Time) (*Synthetic, error) {
	if lib == nil || lib.Len() == 0 {
		return nil, errors.New("synthetic source: empty library")
	}
	if duration <= 0 {
		return nil, errors.New("synthetic source: duration must be positive")
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(cameraID))
	sum := h.Sum64()
	phase := time.Duration(sum % uint64(duration)) // duration > 0 is checked above
	// First schedule point strictly after now with the camera's phase.
	start := now.Truncate(duration).Add(phase)
	if !start.After(now) {
		start = start.Add(duration)
	}
	return &Synthetic{
		lib:      lib,
		duration: duration,
		start:    start,
		offset:   int((sum >> 32) % uint64(lib.Len())), // result < lib.Len(), so it fits in an int
	}, nil
}

// Next waits until the next segment is finished and returns it.
func (s *Synthetic) Next(ctx context.Context) (Recorded, error) {
	startTime := s.start.Add(time.Duration(s.i) * s.duration)
	done := startTime.Add(s.duration)
	if wait := time.Until(done); wait > 0 {
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return Recorded{}, ctx.Err()
		case <-t.C:
		}
	}
	data := s.lib.segments[(s.offset+s.i)%s.lib.Len()]
	s.i++
	return Recorded{StartTime: startTime, Duration: s.duration, Data: data}, nil
}
