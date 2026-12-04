// Package queue is a camera's durable upload queue: segments wait here, on
// disk, until the gateway acknowledges them.
//
// Layout under the queue's directory:
//
//	tmp/                     writes in progress; emptied on Open
//	queue/{seq:010}.ts       segment bytes
//	queue/{seq:010}.meta     segment metadata (JSON); its presence commits the entry
//	quarantine/              entries the gateway refused for good, kept for inspection
//
// Append writes both files in tmp/, flushes them, moves the .ts into queue/,
// flushes the directory, and only then moves the .meta in. So after a crash
// an entry is either complete (both files) or absent (at most a stray .ts,
// which Open deletes). Remove deletes the .meta first for the same reason.
package queue

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/phantomsk/video-ingestion-pipeline/internal/durable"
	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

const (
	dataExt = ".ts"
	metaExt = ".meta"
)

// meta is the on-disk form of segment.Meta.
type meta struct {
	Tenant     string    `json:"tenant"`
	Camera     string    `json:"camera"`
	Seq        uint64    `json:"seq"`
	StartTime  time.Time `json:"start_time"`
	DurationMS int64     `json:"duration_ms"`
	SHA256     string    `json:"sha256"`
	Size       int64     `json:"size"`
}

func toMeta(m segment.Meta) meta {
	return meta{
		Tenant: m.TenantID, Camera: m.CameraID, Seq: m.Seq, StartTime: m.StartTime.UTC(),
		DurationMS: m.Duration.Milliseconds(), SHA256: hex.EncodeToString(m.SHA256[:]), Size: m.Size,
	}
}

func (f meta) segment() (segment.Meta, error) {
	m := segment.Meta{
		TenantID: f.Tenant, CameraID: f.Camera, Seq: f.Seq, StartTime: f.StartTime,
		Duration: time.Duration(f.DurationMS) * time.Millisecond, Size: f.Size,
	}
	sum, err := hex.DecodeString(f.SHA256)
	if err != nil || len(sum) != len(m.SHA256) {
		return m, errors.New("bad sha256")
	}
	copy(m.SHA256[:], sum)
	return m, m.Validate()
}

// Damaged is an entry Open found incomplete or unreadable and moved to
// quarantine/.
type Damaged struct {
	Seq    uint64
	Reason string
}

// Queue is safe for concurrent use by one recorder and one uploader.
type Queue struct {
	dir, tmpDir, queueDir, quarantineDir string

	mu      sync.Mutex
	entries []segment.Meta // ascending seq
	bytes   int64
	ready   chan struct{}
}

// Open loads the queue in dir, creating it if needed, and repairs what a
// crash may have left: it empties tmp/, deletes segment files that have no
// metadata (an append or remove that did not finish), and quarantines
// entries whose files are unreadable or inconsistent.
func Open(dir string) (*Queue, []Damaged, error) {
	q := &Queue{
		dir:           dir,
		tmpDir:        filepath.Join(dir, "tmp"),
		queueDir:      filepath.Join(dir, "queue"),
		quarantineDir: filepath.Join(dir, "quarantine"),
		ready:         make(chan struct{}, 1),
	}
	for _, d := range []string{q.tmpDir, q.queueDir, q.quarantineDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return nil, nil, err
		}
	}
	if err := emptyDir(q.tmpDir); err != nil {
		return nil, nil, err
	}
	damaged, err := q.load()
	if err != nil {
		return nil, nil, err
	}
	for _, d := range []string{q.tmpDir, q.queueDir, q.quarantineDir, dir} {
		if err := durable.SyncDir(d); err != nil {
			return nil, nil, err
		}
	}
	if len(q.entries) > 0 {
		q.signal()
	}
	return q, damaged, nil
}

func emptyDir(dir string) error {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range ents {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

func (q *Queue) load() ([]Damaged, error) {
	ents, err := os.ReadDir(q.queueDir)
	if err != nil {
		return nil, err
	}
	metas := map[uint64]bool{}
	datas := map[uint64]bool{}
	for _, e := range ents {
		name := e.Name()
		ext := filepath.Ext(name)
		seq, err := strconv.ParseUint(strings.TrimSuffix(name, ext), 10, 64)
		if err != nil || (ext != dataExt && ext != metaExt) {
			continue // not ours; leave it alone
		}
		if ext == metaExt {
			metas[seq] = true
		} else {
			datas[seq] = true
		}
	}
	for seq := range datas {
		if !metas[seq] {
			// An append that never committed, or a remove that deleted the
			// metadata and then stopped. Either way, nothing refers to it.
			if err := os.Remove(q.dataPath(seq)); err != nil {
				return nil, err
			}
		}
	}
	var damaged []Damaged
	for seq := range metas {
		m, err := q.loadEntry(seq, datas[seq])
		if err != nil {
			damaged = append(damaged, Damaged{Seq: seq, Reason: err.Error()})
			if err := q.moveToQuarantine(seq); err != nil {
				return nil, err
			}
			continue
		}
		q.entries = append(q.entries, m)
		q.bytes += m.Size
	}
	slices.SortFunc(q.entries, func(a, b segment.Meta) int { return cmpSeq(a.Seq, b.Seq) })
	slices.SortFunc(damaged, func(a, b Damaged) int { return cmpSeq(a.Seq, b.Seq) })
	return damaged, nil
}

func cmpSeq(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func (q *Queue) loadEntry(seq uint64, hasData bool) (segment.Meta, error) {
	if !hasData {
		return segment.Meta{}, errors.New("metadata without segment data")
	}
	b, err := os.ReadFile(q.metaPath(seq))
	if err != nil {
		return segment.Meta{}, err
	}
	var f meta
	if err := json.Unmarshal(b, &f); err != nil {
		return segment.Meta{}, fmt.Errorf("metadata: %w", err)
	}
	m, err := f.segment()
	if err != nil {
		return m, fmt.Errorf("metadata: %w", err)
	}
	if m.Seq != seq {
		return m, fmt.Errorf("metadata seq %d in file for %d", m.Seq, seq)
	}
	st, err := os.Stat(q.dataPath(seq))
	if err != nil {
		return m, err
	}
	if st.Size() != m.Size {
		return m, fmt.Errorf("segment is %d bytes, metadata says %d", st.Size(), m.Size)
	}
	return m, nil
}

func (q *Queue) name(seq uint64, ext string) string { return fmt.Sprintf("%010d%s", seq, ext) }
func (q *Queue) dataPath(seq uint64) string         { return filepath.Join(q.queueDir, q.name(seq, dataExt)) }
func (q *Queue) metaPath(seq uint64) string         { return filepath.Join(q.queueDir, q.name(seq, metaExt)) }

// Append durably adds a segment. m.Size must equal len(data), and m.Seq must
// be above every seq already queued.
//
// If committed is not nil, it runs after the segment is durable on disk but
// before Oldest can return it, so whatever it records (the camera writes its
// ledger line) is in place before an uploader can send and delete the
// segment. If it fails, the segment stays on disk unpublished, and the next
// Open loads it.
func (q *Queue) Append(m segment.Meta, data []byte, committed func() error) error {
	if m.Size != int64(len(data)) {
		return fmt.Errorf("size %d does not match %d bytes of data", m.Size, len(data))
	}
	if err := m.Validate(); err != nil {
		return err
	}
	q.mu.Lock()
	if n := len(q.entries); n > 0 && q.entries[n-1].Seq >= m.Seq {
		q.mu.Unlock()
		return fmt.Errorf("seq %d is not above the newest queued seq %d", m.Seq, q.entries[n-1].Seq)
	}
	q.mu.Unlock()

	metaJSON, err := json.Marshal(toMeta(m))
	if err != nil {
		return err
	}
	tmpData := filepath.Join(q.tmpDir, q.name(m.Seq, dataExt))
	tmpMeta := filepath.Join(q.tmpDir, q.name(m.Seq, metaExt))
	if err := writeSynced(tmpData, data); err != nil {
		return err
	}
	if err := writeSynced(tmpMeta, metaJSON); err != nil {
		return err
	}
	if err := os.Rename(tmpData, q.dataPath(m.Seq)); err != nil {
		return err
	}
	// The data must be in queue/ on disk before the metadata that commits it.
	if err := durable.SyncDir(q.queueDir); err != nil {
		return err
	}
	if err := os.Rename(tmpMeta, q.metaPath(m.Seq)); err != nil {
		return err
	}
	if err := durable.SyncDir(q.queueDir); err != nil {
		return err
	}
	if committed != nil {
		if err := committed(); err != nil {
			return err
		}
	}

	q.mu.Lock()
	q.entries = append(q.entries, m)
	q.bytes += m.Size
	q.mu.Unlock()
	q.signal()
	return nil
}

func writeSynced(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func (q *Queue) signal() {
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

// Ready receives a value after an Append, so a consumer that found the
// queue empty can wait for work.
func (q *Queue) Ready() <-chan struct{} { return q.ready }

// Oldest returns the entry with the lowest seq.
func (q *Queue) Oldest() (segment.Meta, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.entries) == 0 {
		return segment.Meta{}, false
	}
	return q.entries[0], true
}

// Entries returns a copy of every queued entry, oldest first.
func (q *Queue) Entries() []segment.Meta {
	q.mu.Lock()
	defer q.mu.Unlock()
	return slices.Clone(q.entries)
}

// Len is the number of queued segments.
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.entries)
}

// Bytes is the total size of queued segments.
func (q *Queue) Bytes() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes
}

// Read returns a queued segment's bytes.
func (q *Queue) Read(seq uint64) ([]byte, error) {
	return os.ReadFile(q.dataPath(seq))
}

// take removes seq from the in-memory index. It reports false if seq is not
// queued, for example because the recorder dropped it while it was being
// uploaded.
func (q *Queue) take(seq uint64) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	i, found := slices.BinarySearchFunc(q.entries, seq, func(m segment.Meta, s uint64) int { return cmpSeq(m.Seq, s) })
	if !found {
		return false
	}
	q.bytes -= q.entries[i].Size
	q.entries = slices.Delete(q.entries, i, i+1)
	return true
}

// Remove deletes seq after it was acknowledged or deliberately dropped.
// Removing an entry that is not queued is a no-op.
func (q *Queue) Remove(seq uint64) error {
	if !q.take(seq) {
		return nil
	}
	if err := os.Remove(q.metaPath(seq)); err != nil {
		return err
	}
	if err := durable.SyncDir(q.queueDir); err != nil {
		return err
	}
	// A crash here leaves a stray .ts, which Open deletes.
	return os.Remove(q.dataPath(seq))
}

// Quarantine moves seq to quarantine/ instead of deleting it, so a human can
// inspect what the gateway refused. A no-op if seq is not queued.
func (q *Queue) Quarantine(seq uint64) error {
	if !q.take(seq) {
		return nil
	}
	if err := q.moveToQuarantine(seq); err != nil {
		return err
	}
	return durable.SyncDir(q.queueDir)
}

// moveToQuarantine moves whichever of seq's files exist. The data goes
// first: a crash in between leaves metadata without data in queue/, which
// Open quarantines again, rather than data without metadata, which Open
// would delete.
func (q *Queue) moveToQuarantine(seq uint64) error {
	for _, ext := range []string{dataExt, metaExt} {
		src := filepath.Join(q.queueDir, q.name(seq, ext))
		err := os.Rename(src, filepath.Join(q.quarantineDir, q.name(seq, ext)))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return durable.SyncDir(q.quarantineDir)
}

// ReadDir lists the committed entries in a queue directory without opening
// the queue or repairing anything, for the verifier. Entries whose metadata
// cannot be read are skipped.
func ReadDir(dir string) ([]segment.Meta, error) {
	ents, err := os.ReadDir(filepath.Join(dir, "queue"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []segment.Meta
	for _, e := range ents {
		if filepath.Ext(e.Name()) != metaExt {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, "queue", e.Name()))
		if err != nil {
			continue // removed since ReadDir; it was acknowledged
		}
		var f meta
		if json.Unmarshal(b, &f) != nil {
			continue
		}
		if m, err := f.segment(); err == nil {
			out = append(out, m)
		}
	}
	return out, nil
}
