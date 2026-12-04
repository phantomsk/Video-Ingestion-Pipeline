package uploader

import (
	"context"
	"crypto/sha256"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	ingestv1 "github.com/phantomsk/video-ingestion-pipeline/gen/ingest/v1"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/ledger"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/queue"
	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

func TestBackoffBounds(t *testing.T) {
	b := Backoff{Base: 200 * time.Millisecond, Max: 30 * time.Second}
	want := []time.Duration{200, 400, 800, 1600, 3200, 6400, 12800, 25600, 30000, 30000}
	for n, w := range want {
		if got := b.Ceiling(n); got != w*time.Millisecond {
			t.Errorf("Ceiling(%d) = %v, want %v", n, got, w*time.Millisecond)
		}
	}
	if got := b.Ceiling(10_000); got != b.Max {
		t.Errorf("Ceiling(10000) = %v, want the cap (no overflow)", got)
	}
	highest := func(k int64) int64 { return k - 1 }
	lowest := func(int64) int64 { return 0 }
	for n := range 40 {
		if d := b.Delay(n, highest); d != b.Ceiling(n) {
			t.Errorf("Delay(%d) at the top of the range = %v, want %v", n, d, b.Ceiling(n))
		}
		if d := b.Delay(n, lowest); d != 0 {
			t.Errorf("Delay(%d) at the bottom of the range = %v, want 0", n, d)
		}
	}
}

// scripted answers each Upload with the next scripted error (nil = OK).
type scripted struct {
	mu     sync.Mutex
	script []error
	calls  []uint64
	block  bool // block until the call's context is done
}

func (s *scripted) Upload(ctx context.Context, req *ingestv1.UploadRequest, _ ...grpc.CallOption) (*ingestv1.UploadResponse, error) {
	if s.block {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, req.GetSeq())
	if len(s.script) == 0 {
		return &ingestv1.UploadResponse{}, nil
	}
	err := s.script[0]
	s.script = s.script[1:]
	return &ingestv1.UploadResponse{}, err
}

func (s *scripted) seqs() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]uint64(nil), s.calls...)
}

type memLedger struct {
	mu   sync.Mutex
	recs []ledger.Record
}

func (l *memLedger) Append(r ledger.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.recs = append(l.recs, r)
	return nil
}

func (l *memLedger) all() []ledger.Record {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]ledger.Record(nil), l.recs...)
}

type harness struct {
	dir    string
	q      *queue.Queue
	led    *memLedger
	client *scripted
	u      *Uploader

	mu    sync.Mutex
	waits []time.Duration
}

func newHarness(t *testing.T, client *scripted, seqs ...uint64) *harness {
	t.Helper()
	dir := t.TempDir()
	q, _, err := queue.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range seqs {
		data := []byte{byte(s), 'x'}
		m := segment.Meta{
			TenantID: "tenant-1", CameraID: "cam-0001", Seq: s, StartTime: time.Now().Add(-time.Minute),
			Duration: 4 * time.Second, SHA256: sha256.Sum256(data), Size: int64(len(data)),
		}
		if err := q.Append(m, data, nil); err != nil {
			t.Fatal(err)
		}
	}
	h := &harness{dir: dir, q: q, led: &memLedger{}, client: client}
	h.u = &Uploader{
		Queue: q, Ledger: h.led, Client: client, Timeout: time.Second,
		Backoff: Backoff{Base: 100 * time.Millisecond, Max: time.Second},
		Metrics: NewMetrics(prometheus.NewRegistry()),
		Log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		rnd:     func(k int64) int64 { return k - 1 }, // always the top of the range
		sleep: func(ctx context.Context, d time.Duration) error {
			h.mu.Lock()
			h.waits = append(h.waits, d)
			h.mu.Unlock()
			return ctx.Err()
		},
	}
	return h
}

// runUntilEmpty runs the uploader until the queue drains, then stops it.
func (h *harness) runUntilEmpty(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.u.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for h.q.Len() > 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
	if h.q.Len() != 0 {
		t.Fatalf("queue still holds %d segments", h.q.Len())
	}
}

func unavailable() error { return status.Error(codes.Unavailable, "gateway down") }

func TestAcknowledgedSegmentsLeaveTheQueueInOrder(t *testing.T) {
	h := newHarness(t, &scripted{}, 1, 2, 3)
	h.runUntilEmpty(t)
	if got := h.client.seqs(); len(got) != 3 || got[0] != 1 || got[2] != 3 {
		t.Errorf("upload order = %v, want [1 2 3]", got)
	}
	if got := testutil.ToFloat64(h.u.Metrics.uploads.WithLabelValues("OK")); got != 3 {
		t.Errorf("OK uploads = %v", got)
	}
	if len(h.led.all()) != 0 {
		t.Errorf("ledger got records for plain successes: %+v", h.led.all())
	}
}

func TestTransientErrorsAreRetriedWithGrowingBackoff(t *testing.T) {
	h := newHarness(t, &scripted{script: []error{
		unavailable(), status.Error(codes.DeadlineExceeded, "slow"), status.Error(codes.Internal, "db"), nil, // seq 1
		unavailable(), nil, // seq 2
	}}, 1, 2)
	h.runUntilEmpty(t)
	if got := h.client.seqs(); len(got) != 6 {
		t.Errorf("calls = %v, want 4 for seq 1 and 2 for seq 2", got)
	}
	// Ceilings 100, 200, 400 ms for seq 1; the count resets after a success,
	// so seq 2's first retry waits at most 100 ms again.
	want := []time.Duration{100, 200, 400, 100}
	if len(h.waits) != len(want) {
		t.Fatalf("waits = %v", h.waits)
	}
	for i, w := range want {
		if h.waits[i] != w*time.Millisecond {
			t.Errorf("wait %d = %v, want %v", i, h.waits[i], w*time.Millisecond)
		}
	}
}

func TestPermanentErrorsQuarantineWithoutRetry(t *testing.T) {
	for code, reason := range map[codes.Code]string{codes.AlreadyExists: ReasonConflict, codes.InvalidArgument: ReasonInvalid} {
		t.Run(code.String(), func(t *testing.T) {
			h := newHarness(t, &scripted{script: []error{status.Error(code, "no")}}, 1, 2)
			h.runUntilEmpty(t)
			if got := h.client.seqs(); len(got) != 2 {
				t.Errorf("calls = %v, want one per segment (no retry)", got)
			}
			recs := h.led.all()
			if len(recs) != 1 || recs[0].Seq != 1 || recs[0].Status != ledger.Quarantined || recs[0].Reason != reason {
				t.Errorf("ledger = %+v", recs)
			}
			if _, err := os.Stat(filepath.Join(h.dir, "quarantine", "0000000001.ts")); err != nil {
				t.Errorf("segment not kept in quarantine: %v", err)
			}
			if got := testutil.ToFloat64(h.u.Metrics.quarantined.WithLabelValues(reason)); got != 1 {
				t.Errorf("quarantined metric = %v", got)
			}
		})
	}
}

func TestServerRetryHintIsHonored(t *testing.T) {
	st, err := status.New(codes.ResourceExhausted, "busy").WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(2 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, &scripted{script: []error{st.Err()}}, 1)
	h.runUntilEmpty(t)
	if len(h.waits) != 1 || h.waits[0] < 2*time.Second || h.waits[0] > 3*time.Second {
		t.Errorf("waits = %v, want one in [2s, 3s]", h.waits)
	}
}

func TestLocallyCorruptedSegmentIsQuarantined(t *testing.T) {
	client := &scripted{}
	h := newHarness(t, client, 1)
	// Same size, different bytes: only the checksum can tell.
	if err := os.WriteFile(filepath.Join(h.dir, "queue", "0000000001.ts"), []byte("zz"), 0o600); err != nil {
		t.Fatal(err)
	}
	h.runUntilEmpty(t)
	if len(client.seqs()) != 0 {
		t.Error("corrupted bytes were sent to the gateway")
	}
	if recs := h.led.all(); len(recs) != 1 || recs[0].Reason != ReasonCorrupt {
		t.Errorf("ledger = %+v", recs)
	}
}

func TestShutdownMidUploadKeepsTheSegment(t *testing.T) {
	h := newHarness(t, &scripted{block: true}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.u.Run(ctx) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
	if h.q.Len() != 1 {
		t.Error("segment removed although it was never acknowledged")
	}
	if got := testutil.CollectAndCount(h.u.Metrics.uploads); got != 0 {
		t.Errorf("a cancelled upload was counted as an attempt (%d series)", got)
	}
}
