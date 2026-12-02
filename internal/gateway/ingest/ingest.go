// Package ingest is the gateway's write path for one segment.
//
// The order of operations is what makes the system safe:
//
//  1. Verify the bytes match the declared SHA-256.
//  2. Look up (camera, seq). If it exists, answer from the row: same checksum
//     is a duplicate (OK), a different one is a conflict. No write happens.
//  3. PUT the object at its deterministic key.
//  4. INSERT the row with ON CONFLICT DO NOTHING.
//  5. Only then report success, which lets the agent delete its copy.
//
// A crash between 3 and 4 leaves an object without a row; the agent never got
// an ack, so it retries and the retry completes step 4. Step 2 is an
// optimization for retries after a lost ack; step 4's conflict handling is
// what keeps two racing uploads of the same segment correct.
package ingest

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"

	"github.com/phantomsk/video-ingestion-pipeline/internal/db"
	"github.com/phantomsk/video-ingestion-pipeline/internal/objstore"
	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

// Errors returned by Ingest. Callers map them to status codes with errors.Is.
var (
	// ErrInvalid means the request can never succeed as sent.
	ErrInvalid = errors.New("invalid segment")
	// ErrConflict means (camera, seq) is stored with different bytes.
	ErrConflict = errors.New("segment conflict: same camera and seq already stored with a different checksum")
	// ErrUnavailable means storage failed; the same request may succeed later.
	ErrUnavailable = errors.New("storage unavailable")
)

// Objects stores segment bytes.
type Objects interface {
	Put(ctx context.Context, key string, data []byte, m segment.Meta) error
}

// Index stores segment rows.
type Index interface {
	Insert(ctx context.Context, m segment.Meta, objectKey string) (bool, error)
	Lookup(ctx context.Context, cameraID string, seq uint64) (db.Stored, bool, error)
}

// Result describes a successful ingest.
type Result struct {
	Duplicate bool
	ObjectKey string
}

// Service runs the write path.
type Service struct {
	objects Objects
	index   Index
	log     *slog.Logger
}

// New returns a Service.
func New(objects Objects, index Index, log *slog.Logger) *Service {
	return &Service{objects: objects, index: index, log: log}
}

// Ingest stores one segment. m.Size is set from data.
func (s *Service) Ingest(ctx context.Context, m segment.Meta, data []byte) (Result, error) {
	m.Size = int64(len(data))
	if err := m.Validate(); err != nil {
		return Result{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if sha256.Sum256(data) != m.SHA256 {
		return Result{}, fmt.Errorf("%w: data does not match sha256", ErrInvalid)
	}

	if res, done, err := s.fromExisting(ctx, m); done || err != nil {
		return res, err
	}

	key := objstore.Key(m)
	if err := s.objects.Put(ctx, key, data, m); err != nil {
		return Result{}, unavailable(ctx, err)
	}
	inserted, err := s.index.Insert(ctx, m, key)
	if err != nil {
		return Result{}, unavailable(ctx, err)
	}
	if inserted {
		return Result{ObjectKey: key}, nil
	}

	// Another upload of (camera, seq) committed between our lookup and insert.
	res, done, err := s.fromExisting(ctx, m)
	if errors.Is(err, ErrConflict) {
		// Our object sits at a different key from the stored one, with no row
		// pointing at it. The reconciler (batch B7) removes such objects.
		s.log.Warn("racing upload with different bytes left an unreferenced object",
			"camera", m.CameraID, "seq", m.Seq, "object_key", key)
	}
	if err != nil {
		return Result{}, err
	}
	if !done {
		// The conflicting row vanished. Rows are never deleted, so this is a bug.
		return Result{}, fmt.Errorf("segment %s/%d: insert conflicted but no row found", m.CameraID, m.Seq)
	}
	return res, nil
}

// fromExisting answers from an existing row. done is false when there is none.
func (s *Service) fromExisting(ctx context.Context, m segment.Meta) (res Result, done bool, err error) {
	stored, found, err := s.index.Lookup(ctx, m.CameraID, m.Seq)
	if err != nil {
		return Result{}, false, unavailable(ctx, err)
	}
	if !found {
		return Result{}, false, nil
	}
	if stored.SHA256 != m.SHA256 {
		s.log.Error("checksum conflict",
			"camera", m.CameraID, "seq", m.Seq,
			"stored_key", stored.ObjectKey, "incoming_sha256_prefix", fmt.Sprintf("%x", m.SHA256[:6]))
		return Result{}, true, ErrConflict
	}
	return Result{Duplicate: true, ObjectKey: stored.ObjectKey}, true, nil
}

// unavailable wraps a storage error, keeping context errors recognizable so
// a caller's own timeout is reported as a timeout, not an outage.
func unavailable(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("%w: %w", ctxErr, err)
	}
	return fmt.Errorf("%w: %w", ErrUnavailable, err)
}
