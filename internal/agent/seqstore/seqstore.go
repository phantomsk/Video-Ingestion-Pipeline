// Package seqstore hands out a camera's sequence numbers and remembers, on
// disk, which is next.
//
// (camera, seq) identifies a segment everywhere downstream, so a number must
// never be used twice, even across crashes. Reserve therefore saves next+1 to
// disk before it returns next: if the process dies before the save is
// durable, the number was never handed out; if it dies after, the restarted
// process starts above it. A crash can skip a number, which is harmless and
// shows up as a gap; it can never repeat one.
package seqstore

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/phantomsk/video-ingestion-pipeline/internal/durable"
	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

// Store is one camera's sequence counter.
type Store struct {
	mu   sync.Mutex
	path string
	next uint64
	hook durable.StepHook // tests only
}

// Open loads the counter at path. A missing file means a new camera, which
// starts at 0. A file that exists but cannot be parsed is an error: guessing
// could reuse numbers.
func Open(path string) (*Store, error) {
	s := &Store{path: path}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	n, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return nil, fmt.Errorf("sequence file %s is corrupt (%q); refusing to guess", path, b)
	}
	s.next = n
	return s, nil
}

// Next returns the number the next Reserve will hand out.
func (s *Store) Next() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.next
}

// Reserve returns the next number after durably recording that it is used.
// If it returns an error, the number was not handed out, and the caller
// should stop: the disk is failing.
func (s *Store) Reserve() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.next
	if n >= segment.MaxSeq {
		return 0, fmt.Errorf("sequence numbers exhausted at %d", n)
	}
	if err := s.save(n + 1); err != nil {
		return 0, err
	}
	s.next = n + 1
	return n, nil
}

// Raise moves the counter up to at least min. On startup the agent raises it
// above every number found in its queue and ledger, so even a counter file
// restored from an old backup cannot cause reuse.
func (s *Store) Raise(min uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if min <= s.next {
		return nil
	}
	if err := s.save(min); err != nil {
		return err
	}
	s.next = min
	return nil
}

func (s *Store) save(next uint64) error {
	return durable.WriteFileSteps(s.path, []byte(strconv.FormatUint(next, 10)+"\n"), s.hook)
}
