// Package ledger is a camera's append-only record of every segment it
// produced and what became of it, kept so the verifier can prove nothing was
// lost.
//
// Each line is one JSON Record, flushed to disk before Append returns. The
// ledger never says a segment was stored: the gateway's index is the source
// of truth for that. It says what the camera knows: that a segment was
// recorded (and queued), deliberately dropped, or quarantined. The verifier
// joins the two: a recorded segment that is neither stored, nor still
// queued, nor dropped or quarantined on purpose, is lost.
package ledger

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/phantomsk/video-ingestion-pipeline/internal/durable"
)

// Status is what happened to a segment.
type Status string

const (
	// Recorded: the segment was recorded and durably queued for upload.
	Recorded Status = "recorded"
	// DroppedPolicy: the queue was full, so the segment was deleted unsent.
	DroppedPolicy Status = "dropped_policy"
	// Quarantined: the gateway refused it for good (a conflicting checksum or
	// an invalid request), so it was moved aside instead of retried.
	Quarantined Status = "quarantined"
)

// Record is one ledger line.
type Record struct {
	Time   time.Time `json:"time"`
	Tenant string    `json:"tenant"`
	Camera string    `json:"camera"`
	Seq    uint64    `json:"seq"`
	SHA256 string    `json:"sha256"` // hex
	Size   int64     `json:"size"`
	Status Status    `json:"status"`
	Reason string    `json:"reason,omitempty"`
}

// Ledger appends records to one file.
type Ledger struct {
	mu sync.Mutex
	f  *os.File
}

// Open opens the ledger at path for appending, creating it if needed. If a
// crash cut the last line short, that partial line is removed first, so new
// records start on a line of their own. A partial line can only be the
// record being appended at the crash, which was never acknowledged as
// written.
func Open(path string) (*Ledger, error) {
	if err := trimPartialLine(path); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	if err := durable.SyncDir(filepath.Dir(path)); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &Ledger{f: f}, nil
}

func trimPartialLine(path string) error {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) || len(b) == 0 || b[len(b)-1] == '\n' {
		return nil
	}
	if err != nil {
		return err
	}
	keep := bytes.LastIndexByte(b, '\n') + 1 // 0 when there is no complete line
	if err := os.Truncate(path, int64(keep)); err != nil {
		return err
	}
	return durable.SyncFile(path)
}

// Append writes r and flushes it to disk.
func (l *Ledger) Append(r Record) error {
	if r.Time.IsZero() {
		r.Time = time.Now().UTC()
	}
	line, err := json.Marshal(r)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := l.f.Write(line); err != nil {
		return fmt.Errorf("ledger write: %w", err)
	}
	if err := l.f.Sync(); err != nil {
		return fmt.Errorf("ledger sync: %w", err)
	}
	return nil
}

// Close closes the file.
func (l *Ledger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.f.Close()
}

// Read returns every complete record in the ledger at path. A partial last
// line (a crash mid-append) is skipped; a malformed complete line is an
// error, because it means the file was damaged, not just cut short.
func Read(path string) ([]Record, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var out []Record
	r := bufio.NewReader(f)
	for n := 1; ; n++ {
		line, err := r.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			return out, nil // a partial final line, if any, is dropped
		}
		if err != nil {
			return nil, err
		}
		var rec Record
		if err := json.Unmarshal(line, &rec); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, n, err)
		}
		out = append(out, rec)
	}
}
