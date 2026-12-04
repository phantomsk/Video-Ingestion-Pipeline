package agent

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ingestv1 "github.com/phantomsk/video-ingestion-pipeline/gen/ingest/v1"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/ledger"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/queue"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/source"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/uploader"
	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

// listSource returns its segments, then blocks until ctx is done, like a
// camera between segments.
type listSource struct {
	mu   sync.Mutex
	recs []source.Recorded
}

func (s *listSource) Next(ctx context.Context) (source.Recorded, error) {
	s.mu.Lock()
	if len(s.recs) > 0 {
		r := s.recs[0]
		s.recs = s.recs[1:]
		s.mu.Unlock()
		return r, nil
	}
	s.mu.Unlock()
	<-ctx.Done()
	return source.Recorded{}, ctx.Err()
}

func recs(n int) []source.Recorded {
	out := make([]source.Recorded, n)
	t0 := time.Now().Add(-time.Minute)
	for i := range out {
		out[i] = source.Recorded{
			StartTime: t0.Add(time.Duration(i) * 4 * time.Second),
			Duration:  4 * time.Second,
			Data:      []byte{byte(i), 'x'},
		}
	}
	return out
}

// fakeClient records requests; while down is set it fails them.
type fakeClient struct {
	mu   sync.Mutex
	reqs []*ingestv1.UploadRequest
	down bool
}

func (f *fakeClient) Upload(_ context.Context, req *ingestv1.UploadRequest, _ ...grpc.CallOption) (*ingestv1.UploadResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		return nil, status.Error(codes.Unavailable, "down")
	}
	f.reqs = append(f.reqs, req)
	return &ingestv1.UploadResponse{}, nil
}

func (f *fakeClient) seqs() []uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]uint64, len(f.reqs))
	for i, r := range f.reqs {
		out[i] = r.GetSeq()
	}
	return out
}

func newCamera(dir string, src source.Source, client uploader.Client) *Camera {
	return &Camera{
		TenantID:      "tenant-1",
		CameraID:      "cam-0001",
		Source:        src,
		Client:        client,
		StateDir:      dir,
		QueueMaxBytes: segment.MaxObjectSize,
		UploadTimeout: time.Second,
		Backoff:       uploader.Backoff{Base: time.Millisecond, Max: 5 * time.Millisecond},
		Metrics:       NewMetrics(prometheus.NewRegistry()),
		Log:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

// runUntil runs cam until cond holds, then stops it.
func runUntil(t *testing.T, cam *Camera, cond func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- cam.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("condition not met in time (Run returned %v)", <-done)
		}
		select {
		case err := <-done:
			t.Fatalf("Run stopped early: %v", err)
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
}

func readLedger(t *testing.T, dir string) []ledger.Record {
	t.Helper()
	recs, err := ledger.Read(filepath.Join(dir, LedgerFile))
	if err != nil {
		t.Fatal(err)
	}
	return recs
}

func TestCameraRecordsAndUploadsEverySegment(t *testing.T) {
	dir := t.TempDir()
	client := &fakeClient{}
	segs := recs(3)
	cam := newCamera(dir, &listSource{recs: segs}, client)
	runUntil(t, cam, func() bool { return len(client.seqs()) == 3 })

	for i, req := range client.reqs {
		if req.GetSeq() != uint64(i) {
			t.Errorf("request %d seq = %d, want %d", i, req.GetSeq(), i)
		}
		if sum := sha256.Sum256(segs[i].Data); string(req.GetSha256()) != string(sum[:]) {
			t.Errorf("request %d has the wrong checksum", i)
		}
		if req.GetDurationMs() != 4000 || !req.GetStartTime().AsTime().Equal(segs[i].StartTime) {
			t.Errorf("request %d timing = %dms at %v", i, req.GetDurationMs(), req.GetStartTime().AsTime())
		}
		if req.GetTenantId() != "tenant-1" || req.GetCameraId() != "cam-0001" {
			t.Errorf("request %d ids = %s/%s", i, req.GetTenantId(), req.GetCameraId())
		}
	}
	led := readLedger(t, dir)
	if len(led) != 3 || led[2].Status != ledger.Recorded || led[2].Seq != 2 {
		t.Errorf("ledger = %+v", led)
	}
	if left, _ := queue.ReadDir(dir); len(left) != 0 {
		t.Errorf("queue not empty after acknowledgements: %d", len(left))
	}
	if got := testutil.ToFloat64(cam.Metrics.cameras); got != 0 {
		t.Errorf("cameras gauge = %v after stop, want 0", got)
	}
}

func TestSequenceNumbersContinueAcrossRestarts(t *testing.T) {
	dir := t.TempDir()
	client := &fakeClient{}
	seen := map[uint64]bool{}
	var last uint64
	for run := range 3 {
		cam := newCamera(dir, &listSource{recs: recs(2)}, client)
		before := len(client.seqs())
		runUntil(t, cam, func() bool { return len(client.seqs()) == before+2 })
		for _, s := range client.seqs()[before:] {
			if seen[s] {
				t.Fatalf("run %d reused seq %d", run, s)
			}
			if run > 0 && s <= last {
				t.Fatalf("run %d seq %d not above previous run's %d", run, s, last)
			}
			seen[s] = true
			last = s
		}
	}
}

func TestSegmentsSurviveAnOutageAndARestart(t *testing.T) {
	dir := t.TempDir()
	client := &fakeClient{down: true}
	cam := newCamera(dir, &listSource{recs: recs(3)}, client)
	runUntil(t, cam, func() bool { q, _ := queue.ReadDir(dir); return len(q) == 3 })

	client.mu.Lock()
	client.down = false
	client.mu.Unlock()
	cam = newCamera(dir, &listSource{}, client)
	runUntil(t, cam, func() bool { return len(client.seqs()) == 3 })
	if got := client.seqs(); got[0] != 0 || got[2] != 2 {
		t.Errorf("uploaded %v after restart, want [0 1 2]", got)
	}
}

// A crash after queueing a segment but before its ledger line, with a stale
// counter file, is repaired at startup.
func TestRecoveryRepairsLedgerAndCounter(t *testing.T) {
	dir := t.TempDir()
	q, _, err := queue.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("orphan")
	m := segment.Meta{
		TenantID: "tenant-1", CameraID: "cam-0001", Seq: 50, StartTime: time.Now(),
		Duration: 4 * time.Second, SHA256: sha256.Sum256(data), Size: int64(len(data)),
	}
	if err := q.Append(m, data, nil); err != nil {
		t.Fatal(err)
	}

	client := &fakeClient{}
	cam := newCamera(dir, &listSource{recs: recs(1)}, client)
	runUntil(t, cam, func() bool { return len(client.seqs()) == 2 })
	if got := client.seqs(); got[0] != 50 || got[1] <= 50 {
		t.Errorf("uploads = %v, want 50 then a new seq above it", got)
	}
	led := readLedger(t, dir)
	if len(led) < 1 || led[0].Seq != 50 || led[0].Status != ledger.Recorded {
		t.Errorf("ledger = %+v, want the queued seq 50 recorded first", led)
	}
}

func TestFullQueueDropsOldestAndRecordsIt(t *testing.T) {
	dir := t.TempDir()
	client := &fakeClient{down: true}
	// Segments a third of the queue limit: the queue holds three.
	big := make([]source.Recorded, 5)
	for i := range big {
		big[i] = source.Recorded{StartTime: time.Now(), Duration: 4 * time.Second, Data: make([]byte, segment.MaxObjectSize/3)}
		big[i].Data[0] = byte(i)
	}
	cam := newCamera(dir, &listSource{recs: big}, client)
	// 5 recorded + 2 dropped.
	runUntil(t, cam, func() bool {
		recs, _ := ledger.Read(filepath.Join(dir, LedgerFile))
		return len(recs) == 7
	})

	var dropped []uint64
	for _, r := range readLedger(t, dir) {
		if r.Status == ledger.DroppedPolicy {
			dropped = append(dropped, r.Seq)
		}
	}
	if len(dropped) != 2 || dropped[0] != 0 || dropped[1] != 1 {
		t.Errorf("dropped = %v, want [0 1]", dropped)
	}
	left, _ := queue.ReadDir(dir)
	if len(left) != 3 {
		t.Errorf("queue holds %d, want 3", len(left))
	}
	if got := testutil.ToFloat64(cam.Metrics.dropped); got != 2 {
		t.Errorf("dropped metric = %v", got)
	}
}

func TestStateDirectoryIsExclusive(t *testing.T) {
	dir := t.TempDir()
	first := newCamera(dir, &listSource{}, &fakeClient{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- first.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for testutil.ToFloat64(first.Metrics.cameras) != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	second := newCamera(dir, &listSource{}, &fakeClient{})
	if err := second.Run(context.Background()); err == nil {
		t.Error("a second camera ran on the same state directory")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestCorruptCounterStopsTheCamera(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, SeqFile), []byte("garbage"), 0o600); err != nil {
		t.Fatal(err)
	}
	cam := newCamera(dir, &listSource{}, &fakeClient{})
	if err := cam.Run(context.Background()); err == nil || errors.Is(err, context.Canceled) {
		t.Errorf("Run = %v, want an error about the counter", err)
	}
}
