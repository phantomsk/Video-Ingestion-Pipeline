package server

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/phantomsk/video-ingestion-pipeline/gen/ingest/v1"
	"github.com/phantomsk/video-ingestion-pipeline/internal/gateway/ingest"
	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

type fakeIngester struct {
	res  ingest.Result
	err  error
	got  segment.Meta
	data []byte
}

func (f *fakeIngester) Ingest(_ context.Context, m segment.Meta, data []byte) (ingest.Result, error) {
	f.got, f.data = m, data
	return f.res, f.err
}

func newServer(f *fakeIngester) *Server {
	return New(f, prometheus.NewRegistry(), slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func validRequest() *ingestv1.UploadRequest {
	data := []byte("segment")
	sum := sha256.Sum256(data)
	return &ingestv1.UploadRequest{
		TenantId:   "tenant-1",
		CameraId:   "cam-0001",
		Seq:        9,
		StartTime:  timestamppb.New(time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)),
		DurationMs: 4000,
		Sha256:     sum[:],
		Data:       data,
	}
}

func TestUploadPassesMetadataThrough(t *testing.T) {
	f := &fakeIngester{res: ingest.Result{ObjectKey: "k"}}
	s := newServer(f)
	req := validRequest()
	resp, err := s.Upload(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetObjectKey() != "k" || resp.GetDuplicate() {
		t.Errorf("resp = %v", resp)
	}
	want := segment.Meta{
		TenantID: "tenant-1", CameraID: "cam-0001", Seq: 9,
		StartTime: req.GetStartTime().AsTime(), Duration: 4 * time.Second,
		SHA256: sha256.Sum256([]byte("segment")),
	}
	if f.got != want || string(f.data) != "segment" {
		t.Errorf("ingested %+v %q, want %+v", f.got, f.data, want)
	}
	if got := testutil.ToFloat64(s.results.WithLabelValues("new")); got != 1 {
		t.Errorf("new uploads = %v, want 1", got)
	}
	if got := testutil.ToFloat64(s.bytes); got != float64(len("segment")) {
		t.Errorf("stored bytes = %v", got)
	}
}

func TestUploadRejectsMalformedRequests(t *testing.T) {
	tests := map[string]func(*ingestv1.UploadRequest){
		"short sha256":       func(r *ingestv1.UploadRequest) { r.Sha256 = r.Sha256[:31] },
		"missing start_time": func(r *ingestv1.UploadRequest) { r.StartTime = nil },
		"invalid start_time": func(r *ingestv1.UploadRequest) { r.StartTime = &timestamppb.Timestamp{Nanos: -1} },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			f := &fakeIngester{}
			req := validRequest()
			mutate(req)
			_, err := newServer(f).Upload(context.Background(), req)
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("code = %v, want InvalidArgument", status.Code(err))
			}
			if f.data != nil {
				t.Error("malformed request reached the ingest service")
			}
		})
	}
}

func TestUploadErrorMapping(t *testing.T) {
	tests := []struct {
		err    error
		code   codes.Code
		result string
	}{
		{fmt.Errorf("%w: bad", ingest.ErrInvalid), codes.InvalidArgument, "invalid"},
		{ingest.ErrConflict, codes.AlreadyExists, "conflict"},
		{fmt.Errorf("%w: db down", ingest.ErrUnavailable), codes.Unavailable, "unavailable"},
		{fmt.Errorf("%w: slow", context.DeadlineExceeded), codes.DeadlineExceeded, "timeout"},
		{context.Canceled, codes.Canceled, "timeout"},
		{errors.New("surprise"), codes.Internal, "error"},
	}
	for _, tt := range tests {
		t.Run(tt.result+"/"+tt.code.String(), func(t *testing.T) {
			s := newServer(&fakeIngester{err: tt.err})
			_, err := s.Upload(context.Background(), validRequest())
			if status.Code(err) != tt.code {
				t.Errorf("code = %v, want %v", status.Code(err), tt.code)
			}
			if got := testutil.ToFloat64(s.results.WithLabelValues(tt.result)); got != 1 {
				t.Errorf("%s count = %v, want 1", tt.result, got)
			}
		})
	}
}

func TestUploadDuplicateIsOK(t *testing.T) {
	s := newServer(&fakeIngester{res: ingest.Result{Duplicate: true, ObjectKey: "k"}})
	resp, err := s.Upload(context.Background(), validRequest())
	if err != nil || !resp.GetDuplicate() {
		t.Fatalf("resp = %v, err = %v; want duplicate OK", resp, err)
	}
	if got := testutil.ToFloat64(s.bytes); got != 0 {
		t.Errorf("duplicates must not count as stored bytes, got %v", got)
	}
}
