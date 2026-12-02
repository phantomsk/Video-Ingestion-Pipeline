package ingest

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phantomsk/video-ingestion-pipeline/internal/db"
	"github.com/phantomsk/video-ingestion-pipeline/internal/objstore"
	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

// fakeObjects and fakeIndex are in-memory stand-ins. Hooks let a test inject
// failures or simulate a racing writer at an exact step.
type fakeObjects struct {
	mu   sync.Mutex
	puts map[string][]byte
	err  error
}

func (f *fakeObjects) Put(_ context.Context, key string, data []byte, _ segment.Meta) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	if f.puts == nil {
		f.puts = map[string][]byte{}
	}
	f.puts[key] = data
	return nil
}

type rowKey struct {
	camera string
	seq    uint64
}

type fakeIndex struct {
	mu        sync.Mutex
	rows      map[rowKey]db.Stored
	insertErr error
	lookupErr error
	// beforeInsert runs just before Insert takes effect.
	beforeInsert func()
}

func (f *fakeIndex) Insert(_ context.Context, m segment.Meta, key string) (bool, error) {
	if f.beforeInsert != nil {
		f.beforeInsert()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.insertErr != nil {
		return false, f.insertErr
	}
	if f.rows == nil {
		f.rows = map[rowKey]db.Stored{}
	}
	k := rowKey{m.CameraID, m.Seq}
	if _, ok := f.rows[k]; ok {
		return false, nil
	}
	f.rows[k] = db.Stored{SHA256: m.SHA256, ObjectKey: key}
	return true, nil
}

func (f *fakeIndex) Lookup(_ context.Context, camera string, seq uint64) (db.Stored, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lookupErr != nil {
		return db.Stored{}, false, f.lookupErr
	}
	s, ok := f.rows[rowKey{camera, seq}]
	return s, ok, nil
}

func (f *fakeIndex) put(m segment.Meta) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.rows == nil {
		f.rows = map[rowKey]db.Stored{}
	}
	f.rows[rowKey{m.CameraID, m.Seq}] = db.Stored{SHA256: m.SHA256, ObjectKey: objstore.Key(m)}
}

func newSegment(data string) (segment.Meta, []byte) {
	b := []byte(data)
	return segment.Meta{
		TenantID:  "tenant-1",
		CameraID:  "cam-0001",
		Seq:       7,
		StartTime: time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC),
		Duration:  4 * time.Second,
		SHA256:    sha256.Sum256(b),
	}, b
}

func newService(o *fakeObjects, ix *fakeIndex) *Service {
	return New(o, ix, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestIngestNewSegment(t *testing.T) {
	o, ix := &fakeObjects{}, &fakeIndex{}
	m, data := newSegment("video")
	res, err := newService(o, ix).Ingest(context.Background(), m, data)
	if err != nil {
		t.Fatal(err)
	}
	if res.Duplicate || res.ObjectKey != objstore.Key(m) {
		t.Errorf("result = %+v", res)
	}
	if string(o.puts[res.ObjectKey]) != "video" {
		t.Error("object not stored")
	}
	if _, ok, _ := ix.Lookup(context.Background(), m.CameraID, m.Seq); !ok {
		t.Error("row not stored")
	}
}

func TestIngestDuplicateSkipsWrite(t *testing.T) {
	o, ix := &fakeObjects{}, &fakeIndex{}
	m, data := newSegment("video")
	ix.put(m)
	res, err := newService(o, ix).Ingest(context.Background(), m, data)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Duplicate {
		t.Error("want duplicate")
	}
	if len(o.puts) != 0 {
		t.Error("a duplicate must not be written again")
	}
}

func TestIngestConflict(t *testing.T) {
	o, ix := &fakeObjects{}, &fakeIndex{}
	stored, _ := newSegment("original")
	ix.put(stored)
	m, data := newSegment("different")
	_, err := newService(o, ix).Ingest(context.Background(), m, data)
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("err = %v, want ErrConflict", err)
	}
	if len(o.puts) != 0 {
		t.Error("a conflicting segment must not be written")
	}
}

func TestIngestRejectsBadInput(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*segment.Meta, *[]byte)
		want   string
	}{
		{"checksum mismatch", func(_ *segment.Meta, d *[]byte) { *d = []byte("tampered") }, "sha256"},
		{"empty data", func(m *segment.Meta, d *[]byte) { *d = nil; m.SHA256 = sha256.Sum256(nil) }, "size"},
		{"bad camera id", func(m *segment.Meta, _ *[]byte) { m.CameraID = "../etc" }, "camera_id"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o, ix := &fakeObjects{}, &fakeIndex{}
			m, data := newSegment("video")
			tt.mutate(&m, &data)
			_, err := newService(o, ix).Ingest(context.Background(), m, data)
			if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want ErrInvalid mentioning %q", err, tt.want)
			}
			if len(o.puts) != 0 || len(ix.rows) != 0 {
				t.Error("invalid input must not be stored")
			}
		})
	}
}

func TestIngestStorageFailures(t *testing.T) {
	boom := errors.New("boom")
	t.Run("put fails: no row is written", func(t *testing.T) {
		o, ix := &fakeObjects{err: boom}, &fakeIndex{}
		m, data := newSegment("video")
		_, err := newService(o, ix).Ingest(context.Background(), m, data)
		if !errors.Is(err, ErrUnavailable) || !errors.Is(err, boom) {
			t.Errorf("err = %v, want ErrUnavailable wrapping boom", err)
		}
		if len(ix.rows) != 0 {
			t.Error("row written although the object was not")
		}
	})
	t.Run("insert fails", func(t *testing.T) {
		o, ix := &fakeObjects{}, &fakeIndex{insertErr: boom}
		m, data := newSegment("video")
		if _, err := newService(o, ix).Ingest(context.Background(), m, data); !errors.Is(err, ErrUnavailable) {
			t.Errorf("err = %v, want ErrUnavailable", err)
		}
	})
	t.Run("lookup fails", func(t *testing.T) {
		o, ix := &fakeObjects{}, &fakeIndex{lookupErr: boom}
		m, data := newSegment("video")
		if _, err := newService(o, ix).Ingest(context.Background(), m, data); !errors.Is(err, ErrUnavailable) {
			t.Errorf("err = %v, want ErrUnavailable", err)
		}
	})
	t.Run("caller deadline is reported as a deadline, not an outage", func(t *testing.T) {
		o, ix := &fakeObjects{err: boom}, &fakeIndex{}
		m, data := newSegment("video")
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		_, err := newService(o, ix).Ingest(ctx, m, data)
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrUnavailable) {
			t.Errorf("err = %v, want DeadlineExceeded only", err)
		}
	})
}

// Two uploads of the same (camera, seq) both pass the lookup, then race to
// insert. The loser must still get the right answer.
func TestIngestRacingInsert(t *testing.T) {
	t.Run("same bytes: loser reports duplicate", func(t *testing.T) {
		o, ix := &fakeObjects{}, &fakeIndex{}
		m, data := newSegment("video")
		ix.beforeInsert = func() { ix.beforeInsert = nil; ix.put(m) }
		res, err := newService(o, ix).Ingest(context.Background(), m, data)
		if err != nil || !res.Duplicate {
			t.Errorf("res = %+v, err = %v; want duplicate", res, err)
		}
	})
	t.Run("different bytes: loser reports conflict", func(t *testing.T) {
		o, ix := &fakeObjects{}, &fakeIndex{}
		winner, _ := newSegment("winner")
		m, data := newSegment("loser")
		ix.beforeInsert = func() { ix.beforeInsert = nil; ix.put(winner) }
		if _, err := newService(o, ix).Ingest(context.Background(), m, data); !errors.Is(err, ErrConflict) {
			t.Errorf("err = %v, want ErrConflict", err)
		}
	})
}
