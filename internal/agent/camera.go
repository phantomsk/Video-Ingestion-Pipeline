// Package agent runs edge cameras: record a segment, upload it, repeat.
//
// Batch B1 uploads directly with no local buffer and no retries: a failed
// upload is counted and the segment is dropped. Batch B2 adds the durable disk
// queue, persisted sequence numbers, and the retry policy.
package agent

import (
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/phantomsk/video-ingestion-pipeline/gen/ingest/v1"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/source"
	"github.com/phantomsk/video-ingestion-pipeline/internal/metrics"
)

// Uploader is the part of the gRPC client a camera uses.
type Uploader interface {
	Upload(ctx context.Context, req *ingestv1.UploadRequest, opts ...grpc.CallOption) (*ingestv1.UploadResponse, error)
}

// Metrics are shared by every camera in the process. They carry no camera
// label, so 300 cameras don't create 300 series per metric.
type Metrics struct {
	uploads  *prometheus.CounterVec
	duration *prometheus.HistogramVec
	latency  prometheus.Histogram
	bytes    prometheus.Counter
	cameras  prometheus.Gauge
}

// NewMetrics registers agent metrics on reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		uploads: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vip_agent_uploads_total",
			Help: "Upload attempts by gRPC status code.",
		}, []string{"code"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "vip_agent_upload_duration_seconds",
			Help:    "Client-side Upload call latency by gRPC status code.",
			Buckets: metrics.LatencyBuckets,
		}, []string{"code"}),
		latency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "vip_agent_segment_stored_latency_seconds",
			Help:    "Time from a segment finishing recording to the gateway acknowledging it.",
			Buckets: metrics.LatencyBuckets,
		}),
		bytes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "vip_agent_uploaded_bytes_total",
			Help: "Bytes of acknowledged segments.",
		}),
		cameras: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "vip_agent_cameras",
			Help: "Cameras running in this process.",
		}),
	}
	reg.MustRegister(m.uploads, m.duration, m.latency, m.bytes, m.cameras)
	return m
}

// Camera records from a Source and uploads each segment.
type Camera struct {
	TenantID      string
	CameraID      string
	Source        source.Source
	Client        Uploader
	UploadTimeout time.Duration
	// FirstSeq is the first sequence number to use. In B1 the caller derives
	// it from the clock so a restarted camera doesn't reuse numbers; B2
	// replaces this with a counter persisted on disk.
	FirstSeq uint64
	Metrics  *Metrics
	Log      *slog.Logger
}

// Run records and uploads until ctx is done. It returns nil on cancellation
// and an error only if the source fails.
func (c *Camera) Run(ctx context.Context) error {
	c.Metrics.cameras.Inc()
	defer c.Metrics.cameras.Dec()
	log := c.Log.With("camera", c.CameraID)
	seq := c.FirstSeq
	for {
		rec, err := c.Source.Next(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		c.upload(ctx, log, seq, rec)
		seq++
	}
}

func (c *Camera) upload(ctx context.Context, log *slog.Logger, seq uint64, rec source.Recorded) {
	sum := sha256.Sum256(rec.Data)
	req := &ingestv1.UploadRequest{
		TenantId:   c.TenantID,
		CameraId:   c.CameraID,
		Seq:        seq,
		StartTime:  timestamppb.New(rec.StartTime),
		DurationMs: uint32(rec.Duration.Milliseconds()), // segments are seconds long, far below 2^32 ms
		Sha256:     sum[:],
		Data:       rec.Data,
	}
	callCtx, cancel := context.WithTimeout(ctx, c.UploadTimeout)
	defer cancel()
	start := time.Now()
	resp, err := c.Client.Upload(callCtx, req)
	code := status.Code(err)
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return // shutting down; not an upload failure
	}
	c.Metrics.uploads.WithLabelValues(code.String()).Inc()
	c.Metrics.duration.WithLabelValues(code.String()).Observe(time.Since(start).Seconds())
	if code != codes.OK {
		log.Warn("upload failed; segment dropped (retries arrive in B2)", "seq", seq, "code", code.String(), "err", err)
		return
	}
	c.Metrics.latency.Observe(time.Since(rec.StartTime.Add(rec.Duration)).Seconds())
	c.Metrics.bytes.Add(float64(len(rec.Data)))
	if resp.GetDuplicate() {
		log.Info("gateway already had segment", "seq", seq)
	}
}
