// Package uploader sends a camera's queued segments to the gateway, oldest
// first, and decides from each response whether to delete, retry, or
// quarantine the segment.
//
// A segment leaves the queue only when the gateway acknowledges it, and the
// gateway acknowledges only after the segment is committed to object storage
// and the index. Every failure that might be temporary is retried; uploads
// are idempotent on (camera, seq), so retrying something the gateway already
// stored just returns duplicate=true.
//
// Responses and what the uploader does:
//
//	OK                                  delete from the queue
//	ALREADY_EXISTS                      quarantine: same seq, different bytes; never retried
//	INVALID_ARGUMENT                    quarantine: the request is malformed; never retried
//	RESOURCE_EXHAUSTED with RetryInfo   wait the server's hint plus jitter, retry
//	anything else                       exponential backoff with full jitter, retry
package uploader

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/phantomsk/video-ingestion-pipeline/gen/ingest/v1"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/ledger"
	"github.com/phantomsk/video-ingestion-pipeline/internal/metrics"
	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

// Client is the part of the gRPC client the uploader uses.
type Client interface {
	Upload(ctx context.Context, req *ingestv1.UploadRequest, opts ...grpc.CallOption) (*ingestv1.UploadResponse, error)
}

// Queue is the part of queue.Queue the uploader uses.
type Queue interface {
	Oldest() (segment.Meta, bool)
	Read(seq uint64) ([]byte, error)
	Remove(seq uint64) error
	Quarantine(seq uint64) error
	Ready() <-chan struct{}
}

// Ledger is the part of ledger.Ledger the uploader uses.
type Ledger interface {
	Append(ledger.Record) error
}

// Backoff is exponential backoff with full jitter: the wait before retry n
// (from 0) is uniformly random in [0, min(Max, Base*2^n)]. Randomizing the
// whole interval spreads out a fleet of cameras that all failed at the same
// moment, so they don't retry in lockstep when the gateway comes back.
type Backoff struct {
	Base time.Duration
	Max  time.Duration
}

// DefaultBackoff starts at 200 ms and caps at 30 s.
var DefaultBackoff = Backoff{Base: 200 * time.Millisecond, Max: 30 * time.Second}

// Ceiling is the upper bound of the wait before retry n.
func (b Backoff) Ceiling(n int) time.Duration {
	c := b.Base
	for range n {
		if c >= b.Max/2 {
			return b.Max
		}
		c *= 2
	}
	return min(c, b.Max)
}

// Delay picks the wait before retry n; rnd(k) must return a value in [0, k).
func (b Backoff) Delay(n int, rnd func(int64) int64) time.Duration {
	return time.Duration(rnd(int64(b.Ceiling(n)) + 1))
}

// Quarantine reasons, used in the ledger and as a metric label.
const (
	ReasonConflict   = "checksum_conflict"
	ReasonInvalid    = "invalid_argument"
	ReasonUnreadable = "unreadable"
	ReasonCorrupt    = "local_checksum_mismatch"
)

type action int

const (
	actDone action = iota
	actRetry
	actQuarantine
)

// classify maps an Upload result to what to do next. hint is the server's
// requested wait, if it sent one.
func classify(err error) (act action, hint time.Duration, reason string) {
	if err == nil {
		return actDone, 0, ""
	}
	st := status.Convert(err)
	switch st.Code() {
	case codes.AlreadyExists:
		return actQuarantine, 0, ReasonConflict
	case codes.InvalidArgument:
		return actQuarantine, 0, ReasonInvalid
	case codes.ResourceExhausted:
		for _, d := range st.Details() {
			if ri, ok := d.(*errdetails.RetryInfo); ok && ri.GetRetryDelay() != nil {
				return actRetry, ri.GetRetryDelay().AsDuration(), ""
			}
		}
	}
	return actRetry, 0, ""
}

// Metrics are shared by every camera's uploader in the process.
type Metrics struct {
	uploads     *prometheus.CounterVec
	duration    *prometheus.HistogramVec
	latency     prometheus.Histogram
	bytes       prometheus.Counter
	duplicates  prometheus.Counter
	retries     prometheus.Counter
	quarantined *prometheus.CounterVec
}

// NewMetrics registers uploader metrics on reg.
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
			Help:    "Time from a segment finishing recording to the gateway acknowledging it, including time queued.",
			Buckets: metrics.LatencyBuckets,
		}),
		bytes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "vip_agent_uploaded_bytes_total",
			Help: "Bytes of acknowledged segments.",
		}),
		duplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "vip_agent_duplicate_acks_total",
			Help: "Acknowledgements for segments the gateway already had (retries after a lost ack or a crash).",
		}),
		retries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "vip_agent_upload_retries_total",
			Help: "Failed uploads that will be retried.",
		}),
		quarantined: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vip_agent_segments_quarantined_total",
			Help: "Segments moved to quarantine instead of uploaded, by reason. Should stay at zero.",
		}, []string{"reason"}),
	}
	reg.MustRegister(m.uploads, m.duration, m.latency, m.bytes, m.duplicates, m.retries, m.quarantined)
	return m
}

// Quarantined counts a segment quarantined outside the uploader, such as one
// found damaged when the queue was opened.
func (m *Metrics) Quarantined(reason string) { m.quarantined.WithLabelValues(reason).Inc() }

// Uploader drains one camera's queue.
type Uploader struct {
	Queue   Queue
	Ledger  Ledger
	Client  Client
	Timeout time.Duration // per Upload call
	Backoff Backoff
	Metrics *Metrics
	Log     *slog.Logger

	// Tests replace these.
	sleep func(context.Context, time.Duration) error
	rnd   func(int64) int64
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Run uploads until ctx is done, then returns nil. It returns an error only
// if the ledger or queue cannot be written, meaning the disk is failing and
// the camera cannot keep its guarantees.
func (u *Uploader) Run(ctx context.Context) error {
	if u.sleep == nil {
		u.sleep = sleepCtx
	}
	if u.rnd == nil {
		u.rnd = rand.Int64N
	}
	failures := 0
	for {
		m, ok := u.Queue.Oldest()
		if !ok {
			select {
			case <-ctx.Done():
				return nil
			case <-u.Queue.Ready():
				continue
			}
		}
		data, err := u.Queue.Read(m.Seq)
		if err != nil {
			if cur, ok := u.Queue.Oldest(); !ok || cur.Seq != m.Seq {
				continue // dropped by the recorder while we looked at it
			}
			if err := u.quarantine(m, ReasonUnreadable, err); err != nil {
				return err
			}
			continue
		}
		if sha256.Sum256(data) != m.SHA256 {
			if err := u.quarantine(m, ReasonCorrupt, errors.New("queued bytes do not match their checksum")); err != nil {
				return err
			}
			continue
		}

		resp, err := u.upload(ctx, m, data)
		if ctx.Err() != nil {
			return nil // shutting down; the segment stays queued
		}
		act, hint, reason := classify(err)
		switch act {
		case actDone:
			failures = 0
			u.Metrics.latency.Observe(time.Since(m.StartTime.Add(m.Duration)).Seconds())
			u.Metrics.bytes.Add(float64(len(data)))
			if resp.GetDuplicate() {
				u.Metrics.duplicates.Inc()
			}
			if err := u.Queue.Remove(m.Seq); err != nil {
				return fmt.Errorf("remove acknowledged seq %d: %w", m.Seq, err)
			}
		case actQuarantine:
			failures = 0
			if err := u.quarantine(m, reason, err); err != nil {
				return err
			}
		case actRetry:
			wait := u.Backoff.Delay(failures, u.rnd)
			if hint > 0 {
				wait = hint + time.Duration(u.rnd(int64(hint/2)+1))
			}
			failures++
			u.Metrics.retries.Inc()
			if failures == 1 || failures%10 == 0 {
				u.Log.Warn("upload failed; will retry", "seq", m.Seq, "attempt", failures,
					"code", status.Code(err).String(), "wait", wait.Round(time.Millisecond), "err", err)
			}
			if u.sleep(ctx, wait) != nil {
				return nil
			}
		}
	}
}

func (u *Uploader) upload(ctx context.Context, m segment.Meta, data []byte) (*ingestv1.UploadResponse, error) {
	req := &ingestv1.UploadRequest{
		TenantId:   m.TenantID,
		CameraId:   m.CameraID,
		Seq:        m.Seq,
		StartTime:  timestamppb.New(m.StartTime),
		DurationMs: uint32(m.Duration.Milliseconds()), // Validate caps duration at a minute
		Sha256:     m.SHA256[:],
		Data:       data,
	}
	callCtx, cancel := context.WithTimeout(ctx, u.Timeout)
	defer cancel()
	start := time.Now()
	resp, err := u.Client.Upload(callCtx, req)
	if ctx.Err() == nil {
		code := status.Code(err).String()
		u.Metrics.uploads.WithLabelValues(code).Inc()
		u.Metrics.duration.WithLabelValues(code).Observe(time.Since(start).Seconds())
	}
	return resp, err
}

// quarantine records the decision in the ledger before moving the files, so
// a crash in between leaves the segment explained.
func (u *Uploader) quarantine(m segment.Meta, reason string, cause error) error {
	u.Log.Error("segment quarantined; it will not be uploaded", "seq", m.Seq, "reason", reason, "err", cause)
	u.Metrics.quarantined.WithLabelValues(reason).Inc()
	if err := u.Ledger.Append(ledger.Record{
		Tenant: m.TenantID, Camera: m.CameraID, Seq: m.Seq, SHA256: fmt.Sprintf("%x", m.SHA256),
		Size: m.Size, Status: ledger.Quarantined, Reason: reason,
	}); err != nil {
		return fmt.Errorf("ledger: %w", err)
	}
	if err := u.Queue.Quarantine(m.Seq); err != nil {
		return fmt.Errorf("quarantine seq %d: %w", m.Seq, err)
	}
	return nil
}
