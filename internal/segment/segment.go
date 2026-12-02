// Package segment defines the metadata that identifies a stored video
// segment, shared by the gateway, the index, and object storage.
package segment

import (
	"errors"
	"fmt"
	"math"
	"time"
)

// Meta describes one segment. (CameraID, Seq) is its identity; SHA256 tells
// a retry of the same bytes apart from a different segment under the same key.
type Meta struct {
	TenantID  string
	CameraID  string
	Seq       uint64
	StartTime time.Time
	Duration  time.Duration
	SHA256    [32]byte
	Size      int64
}

// Limits on segment metadata.
const (
	MaxIDLen      = 64
	MaxDuration   = time.Minute
	MaxSeq        = math.MaxInt64 // stored in a Postgres BIGINT
	MaxObjectSize = 8 << 20       // 8 MiB
)

// ValidID reports whether s is a valid tenant or camera ID: 1 to 64
// characters from [a-z0-9_-]. IDs become object key path segments, so this
// rule also keeps keys free of '/', '..', and anything needing escaping.
func ValidID(s string) bool {
	if len(s) == 0 || len(s) > MaxIDLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' && c != '_' {
			return false
		}
	}
	return true
}

// Validate checks every field of m.
func (m Meta) Validate() error {
	var errs []error
	if !ValidID(m.TenantID) {
		errs = append(errs, fmt.Errorf("tenant_id %q: must be 1-%d chars of [a-z0-9_-]", m.TenantID, MaxIDLen))
	}
	if !ValidID(m.CameraID) {
		errs = append(errs, fmt.Errorf("camera_id %q: must be 1-%d chars of [a-z0-9_-]", m.CameraID, MaxIDLen))
	}
	if m.Seq > MaxSeq {
		errs = append(errs, fmt.Errorf("seq %d: exceeds %d", m.Seq, uint64(MaxSeq)))
	}
	if m.StartTime.IsZero() {
		errs = append(errs, errors.New("start_time: required"))
	}
	if m.Duration <= 0 || m.Duration > MaxDuration {
		errs = append(errs, fmt.Errorf("duration %s: must be in (0, %s]", m.Duration, MaxDuration))
	}
	if m.Size <= 0 || m.Size > MaxObjectSize {
		errs = append(errs, fmt.Errorf("size %d: must be in [1, %d]", m.Size, MaxObjectSize))
	}
	return errors.Join(errs...)
}
