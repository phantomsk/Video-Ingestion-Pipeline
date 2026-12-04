package queue

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

func seg(seq uint64, data []byte) segment.Meta {
	return segment.Meta{
		TenantID: "tenant-1", CameraID: "cam-0001", Seq: seq,
		StartTime: time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC).Add(time.Duration(seq) * 4 * time.Second),
		Duration:  4 * time.Second, SHA256: sha256.Sum256(data), Size: int64(len(data)),
	}
}

func data(seq uint64) []byte { return []byte{byte(seq), 'd', 'a', 't', 'a'} }

func mustOpen(t *testing.T, dir string) (*Queue, []Damaged) {
	t.Helper()
	q, damaged, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	return q, damaged
}

func appendN(t *testing.T, q *Queue, seqs ...uint64) {
	t.Helper()
	for _, s := range seqs {
		if err := q.Append(seg(s, data(s)), data(s), nil); err != nil {
			t.Fatal(err)
		}
	}
}

func seqs(ms []segment.Meta) []uint64 {
	out := make([]uint64, len(ms))
	for i, m := range ms {
		out[i] = m.Seq
	}
	return out
}

func TestOrderSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	q, _ := mustOpen(t, dir)
	// 9 and 10 sort differently as strings and numbers.
	appendN(t, q, 3, 9, 10, 11)
	if err := q.Remove(9); err != nil {
		t.Fatal(err)
	}

	q2, damaged := mustOpen(t, dir)
	if len(damaged) != 0 {
		t.Errorf("damaged = %v", damaged)
	}
	if got := seqs(q2.Entries()); !slices.Equal(got, []uint64{3, 10, 11}) {
		t.Errorf("after restart entries = %v, want [3 10 11]", got)
	}
	if q2.Bytes() != 3*int64(len(data(0))) || q2.Len() != 3 {
		t.Errorf("Bytes = %d, Len = %d", q2.Bytes(), q2.Len())
	}
	got, err := q2.Read(10)
	if err != nil || string(got) != string(data(10)) {
		t.Errorf("Read(10) = %q, %v", got, err)
	}
	m, _ := q2.Oldest()
	if m.SHA256 != sha256.Sum256(data(3)) || !m.StartTime.Equal(seg(3, nil).StartTime) {
		t.Errorf("metadata did not round-trip: %+v", m)
	}
	select {
	case <-q2.Ready():
	default:
		t.Error("a reopened non-empty queue is not Ready")
	}
}

func TestAppendRejectsOutOfOrderSeq(t *testing.T) {
	q, _ := mustOpen(t, t.TempDir())
	appendN(t, q, 5)
	if err := q.Append(seg(5, data(5)), data(5), nil); err == nil {
		t.Error("Append accepted a repeated seq")
	}
	if err := q.Append(seg(4, data(4)), data(4), nil); err == nil {
		t.Error("Append accepted a lower seq")
	}
}

func TestRemoveAndQuarantineAreIdempotent(t *testing.T) {
	dir := t.TempDir()
	q, _ := mustOpen(t, dir)
	appendN(t, q, 1, 2)
	if err := q.Quarantine(1); err != nil {
		t.Fatal(err)
	}
	if err := q.Quarantine(1); err != nil {
		t.Fatal(err)
	}
	if err := q.Remove(1); err != nil {
		t.Fatal(err)
	}
	if got := seqs(q.Entries()); !slices.Equal(got, []uint64{2}) {
		t.Errorf("entries = %v, want [2]", got)
	}
	for _, ext := range []string{dataExt, metaExt} {
		if _, err := os.Stat(filepath.Join(dir, "quarantine", "0000000001"+ext)); err != nil {
			t.Errorf("quarantined %s missing: %v", ext, err)
		}
	}
}

// What a crash can leave behind, and how Open repairs it.
func TestOpenRepairsCrashLeftovers(t *testing.T) {
	dir := t.TempDir()
	q, _ := mustOpen(t, dir)
	appendN(t, q, 1, 2, 3)
	qd := filepath.Join(dir, "queue")

	// Crash during Append, before the commit: files in tmp/, and a .ts
	// already moved into queue/ without its .meta.
	_ = os.WriteFile(filepath.Join(dir, "tmp", "0000000004.ts"), []byte("partial"), 0o600)
	_ = os.WriteFile(filepath.Join(qd, "0000000005.ts"), []byte("uncommitted"), 0o600)
	// Crash during Quarantine, between moving the .ts and the .meta.
	_ = os.Rename(filepath.Join(qd, "0000000002.ts"), filepath.Join(dir, "quarantine", "0000000002.ts"))
	// Damaged metadata.
	_ = os.WriteFile(filepath.Join(qd, "0000000003.meta"), []byte("{not json"), 0o600)

	q2, damaged := mustOpen(t, dir)
	if got := seqs(q2.Entries()); !slices.Equal(got, []uint64{1}) {
		t.Errorf("entries = %v, want [1]", got)
	}
	if len(damaged) != 2 || damaged[0].Seq != 2 || damaged[1].Seq != 3 {
		t.Errorf("damaged = %+v, want seqs 2 and 3", damaged)
	}
	for _, p := range []string{filepath.Join(dir, "tmp", "0000000004.ts"), filepath.Join(qd, "0000000005.ts")} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Errorf("%s not cleaned up", p)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "quarantine", "0000000002.meta")); err != nil {
		t.Errorf("half-quarantined entry not finished: %v", err)
	}
	// The repaired queue accepts new appends.
	appendN(t, q2, 6)
}

func TestSizeMismatchIsDamaged(t *testing.T) {
	dir := t.TempDir()
	q, _ := mustOpen(t, dir)
	appendN(t, q, 1)
	_ = os.WriteFile(filepath.Join(dir, "queue", "0000000001.ts"), []byte("x"), 0o600)
	q2, damaged := mustOpen(t, dir)
	if q2.Len() != 0 || len(damaged) != 1 {
		t.Errorf("Len = %d, damaged = %v", q2.Len(), damaged)
	}
}

func TestReadDir(t *testing.T) {
	dir := t.TempDir()
	q, _ := mustOpen(t, dir)
	appendN(t, q, 7, 8)
	got, err := ReadDir(dir)
	if err != nil || len(got) != 2 {
		t.Fatalf("ReadDir = %v, %v", got, err)
	}
	if got, err := ReadDir(filepath.Join(dir, "missing")); err != nil || got != nil {
		t.Errorf("ReadDir of missing dir = %v, %v", got, err)
	}
}

func TestCommittedRunsBeforeTheEntryIsVisible(t *testing.T) {
	dir := t.TempDir()
	q, _ := mustOpen(t, dir)
	var visibleDuringCallback bool
	err := q.Append(seg(1, data(1)), data(1), func() error {
		_, visibleDuringCallback = q.Oldest()
		return nil
	})
	if err != nil || visibleDuringCallback {
		t.Fatalf("Append = %v; entry visible during callback = %v", err, visibleDuringCallback)
	}

	// A failing callback leaves the entry unpublished, but durable: the next
	// Open loads it.
	errLedger := errors.New("ledger write failed")
	if err := q.Append(seg(2, data(2)), data(2), func() error { return errLedger }); !errors.Is(err, errLedger) {
		t.Fatalf("Append = %v, want the callback's error", err)
	}
	if got := seqs(q.Entries()); !slices.Equal(got, []uint64{1}) {
		t.Errorf("entries = %v, want [1]", got)
	}
	q2, _ := mustOpen(t, dir)
	if got := seqs(q2.Entries()); !slices.Equal(got, []uint64{1, 2}) {
		t.Errorf("after reopen entries = %v, want [1 2]", got)
	}
}
