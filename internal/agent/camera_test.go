package agent

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ingestv1 "github.com/phantomsk/video-ingestion-pipeline/gen/ingest/v1"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/source"
)

// listSource returns its segments, then fails with errEnd.
type listSource struct {
	recs []source.Recorded
	err  error
}

var errEnd = errors.New("end of test source")

func (s *listSource) Next(ctx context.Context) (source.Recorded, error) {
	if err := ctx.Err(); err != nil {
		return source.Recorded{}, err
	}
	if len(s.recs) == 0 {
		if s.err != nil {
			return source.Recorded{}, s.err
		}
		return source.Recorded{}, errEnd
	}
	r := s.recs[0]
	s.recs = s.recs[1:]
	return r, nil
}

// fakeClient records requests and fails the ones listed in fail.
type fakeClient struct {
	mu   sync.Mutex
	reqs []*ingestv1.UploadRequest
	fail map[uint64]codes.Code
}

func (f *fakeClient) Upload(_ context.Context, req *ingestv1.UploadRequest, _ ...grpc.CallOption) (*ingestv1.UploadResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, req)
	if code, ok := f.fail[req.GetSeq()]; ok {
		return nil, status.Error(code, "injected")
	}
	return &ingestv1.UploadResponse{}, nil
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

func newCamera(src source.Source, client Uploader, reg prometheus.Registerer) *Camera {
	return &Camera{
		TenantID:      "tenant-1",
		CameraID:      "cam-0001",
		Source:        src,
		Client:        client,
		UploadTimeout: time.Second,
		FirstSeq:      100,
		Metrics:       NewMetrics(reg),
		Log:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func TestCameraUploadsEverySegment(t *testing.T) {
	client := &fakeClient{}
	segs := recs(3)
	cam := newCamera(&listSource{recs: segs}, client, prometheus.NewRegistry())
	if err := cam.Run(context.Background()); !errors.Is(err, errEnd) {
		t.Fatalf("Run = %v, want the source's error", err)
	}
	if len(client.reqs) != 3 {
		t.Fatalf("uploaded %d segments, want 3", len(client.reqs))
	}
	for i, req := range client.reqs {
		if req.GetSeq() != uint64(100+i) {
			t.Errorf("request %d seq = %d, want %d", i, req.GetSeq(), 100+i)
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
	if got := testutil.ToFloat64(cam.Metrics.uploads.WithLabelValues("OK")); got != 3 {
		t.Errorf("OK uploads = %v, want 3", got)
	}
}

func TestCameraContinuesAfterFailedUpload(t *testing.T) {
	client := &fakeClient{fail: map[uint64]codes.Code{101: codes.Unavailable}}
	cam := newCamera(&listSource{recs: recs(3)}, client, prometheus.NewRegistry())
	_ = cam.Run(context.Background())
	if len(client.reqs) != 3 {
		t.Fatalf("uploaded %d segments, want 3 (a failure must not stop the camera)", len(client.reqs))
	}
	if got := testutil.ToFloat64(cam.Metrics.uploads.WithLabelValues("Unavailable")); got != 1 {
		t.Errorf("Unavailable uploads = %v, want 1", got)
	}
	// A failed segment's seq is not reused: the next segment gets the next number.
	if client.reqs[2].GetSeq() != 102 {
		t.Errorf("third seq = %d, want 102", client.reqs[2].GetSeq())
	}
}

func TestCameraStopsCleanlyOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cam := newCamera(&listSource{recs: recs(1)}, &fakeClient{}, prometheus.NewRegistry())
	if err := cam.Run(ctx); err != nil {
		t.Errorf("Run after cancel = %v, want nil", err)
	}
	if got := testutil.ToFloat64(cam.Metrics.cameras); got != 0 {
		t.Errorf("cameras gauge = %v after stop, want 0", got)
	}
}
