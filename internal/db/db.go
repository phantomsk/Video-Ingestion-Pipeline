// Package db is the Postgres segment index.
package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

// Open connects to Postgres and waits until it answers a ping, retrying
// until ctx is done. Containers start in any order, so a gateway that comes
// up before Postgres waits instead of crashing.
func Open(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse postgres url: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	delay := 250 * time.Millisecond
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err = pool.Ping(pingCtx)
		cancel()
		if err == nil {
			return pool, nil
		}
		select {
		case <-ctx.Done():
			pool.Close()
			return nil, fmt.Errorf("postgres not reachable: %w (last error: %w)", ctx.Err(), err)
		case <-time.After(delay):
		}
		delay = min(delay*2, 5*time.Second)
	}
}

// Index stores and looks up segment rows.
type Index struct {
	pool *pgxpool.Pool
}

// NewIndex returns an Index backed by pool.
func NewIndex(pool *pgxpool.Pool) *Index { return &Index{pool: pool} }

// Stored is what the index knows about a committed segment.
type Stored struct {
	SHA256     [32]byte
	ObjectKey  string
	ReceivedAt time.Time
}

// Insert adds a row for m stored at objectKey. It reports false, with no
// error, when (camera_id, seq) already exists; the existing row is unchanged.
func (ix *Index) Insert(ctx context.Context, m segment.Meta, objectKey string) (bool, error) {
	tag, err := ix.pool.Exec(ctx, `
		INSERT INTO segments
			(camera_id, seq, tenant_id, start_time, duration_ms, size_bytes, sha256, object_key)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (camera_id, seq) DO NOTHING`,
		m.CameraID, int64(m.Seq), m.TenantID, m.StartTime, m.Duration.Milliseconds(), // Meta.Validate keeps Seq <= MaxInt64
		m.Size, m.SHA256[:], objectKey)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// Lookup returns the stored row for (cameraID, seq), or found=false.
func (ix *Index) Lookup(ctx context.Context, cameraID string, seq uint64) (s Stored, found bool, err error) {
	var sum []byte
	err = ix.pool.QueryRow(ctx,
		`SELECT sha256, object_key, received_at FROM segments WHERE camera_id = $1 AND seq = $2`,
		cameraID, int64(seq), // Meta.Validate keeps Seq <= MaxInt64
	).Scan(&sum, &s.ObjectKey, &s.ReceivedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Stored{}, false, nil
	}
	if err != nil {
		return Stored{}, false, err
	}
	if len(sum) != len(s.SHA256) {
		return Stored{}, false, fmt.Errorf("segment %s/%d: stored sha256 has %d bytes", cameraID, seq, len(sum))
	}
	copy(s.SHA256[:], sum)
	return s, true, nil
}

// Row is a segment row, for listing.
type Row struct {
	Meta       segment.Meta
	ObjectKey  string
	ReceivedAt time.Time
}

const rowColumns = `tenant_id, camera_id, seq, start_time, duration_ms, size_bytes, sha256, object_key, received_at`

// List returns up to limit of a camera's most recent segments, newest first.
func (ix *Index) List(ctx context.Context, cameraID string, limit int) ([]Row, error) {
	rows, err := ix.pool.Query(ctx, `SELECT `+rowColumns+`
		FROM segments WHERE camera_id = $1 ORDER BY seq DESC LIMIT $2`, cameraID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanRow)
}

// ListCameras returns every row for the given cameras, ordered by camera and
// seq. The verifier uses it to compare the index with agent ledgers.
func (ix *Index) ListCameras(ctx context.Context, cameraIDs []string) ([]Row, error) {
	rows, err := ix.pool.Query(ctx, `SELECT `+rowColumns+`
		FROM segments WHERE camera_id = ANY($1) ORDER BY camera_id, seq`, cameraIDs)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanRow)
}

func scanRow(r pgx.CollectableRow) (Row, error) {
	var (
		out   Row
		seq   int64
		durMS int64
		sum   []byte
	)
	err := r.Scan(&out.Meta.TenantID, &out.Meta.CameraID, &seq, &out.Meta.StartTime,
		&durMS, &out.Meta.Size, &sum, &out.ObjectKey, &out.ReceivedAt)
	if err != nil {
		return Row{}, err
	}
	out.Meta.Seq = uint64(seq) // the CHECK constraint keeps seq >= 0
	out.Meta.Duration = time.Duration(durMS) * time.Millisecond
	copy(out.Meta.SHA256[:], sum)
	return out, nil
}
