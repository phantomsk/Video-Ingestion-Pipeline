// Package server exposes the ingest write path over gRPC and maps its errors
// to the status codes agents act on (see proto/ingest/v1/ingest.proto).
package server

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ingestv1 "github.com/phantomsk/video-ingestion-pipeline/gen/ingest/v1"
	"github.com/phantomsk/video-ingestion-pipeline/internal/gateway/ingest"
	"github.com/phantomsk/video-ingestion-pipeline/internal/metrics"
	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

// MaxRecvMsgSize allows a maximum-size segment plus room for the other fields.
const MaxRecvMsgSize = segment.MaxObjectSize + 1<<20

// Ingester stores one segment.
type Ingester interface {
	Ingest(ctx context.Context, m segment.Meta, data []byte) (ingest.Result, error)
}

// Server implements ingestv1.IngestServiceServer.
type Server struct {
	ingestv1.UnimplementedIngestServiceServer
	svc Ingester
	log *slog.Logger

	results  *prometheus.CounterVec
	bytes    prometheus.Counter
	duration *prometheus.HistogramVec
}

// New returns a Server and registers its metrics on reg.
func New(svc Ingester, reg prometheus.Registerer, log *slog.Logger) *Server {
	s := &Server{
		svc: svc,
		log: log,
		results: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vip_gateway_uploads_total",
			Help: "Upload calls by result: new, duplicate, conflict, invalid, unavailable, timeout, error.",
		}, []string{"result"}),
		bytes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "vip_gateway_stored_bytes_total",
			Help: "Bytes of newly stored segments (duplicates excluded).",
		}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "vip_gateway_rpc_duration_seconds",
			Help:    "Server-side gRPC call latency by method and status code.",
			Buckets: metrics.LatencyBuckets,
		}, []string{"method", "code"}),
	}
	// Pre-create the result series so dashboards show zeros, not gaps.
	for _, r := range []string{"new", "duplicate", "conflict", "invalid", "unavailable", "timeout", "error"} {
		s.results.WithLabelValues(r)
	}
	reg.MustRegister(s.results, s.bytes, s.duration)
	return s
}

// UnaryInterceptor records the latency and status code of every call.
func (s *Server) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		s.duration.WithLabelValues(info.FullMethod, status.Code(err).String()).Observe(time.Since(start).Seconds())
		return resp, err
	}
}

// Upload stores one segment. See the service comment in ingest.proto.
func (s *Server) Upload(ctx context.Context, req *ingestv1.UploadRequest) (*ingestv1.UploadResponse, error) {
	m, err := toMeta(req)
	if err != nil {
		s.results.WithLabelValues("invalid").Inc()
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	res, err := s.svc.Ingest(ctx, m, req.GetData())
	if err != nil {
		return nil, s.toStatus(err, m)
	}
	if res.Duplicate {
		s.results.WithLabelValues("duplicate").Inc()
	} else {
		s.results.WithLabelValues("new").Inc()
		s.bytes.Add(float64(len(req.GetData())))
	}
	return &ingestv1.UploadResponse{Duplicate: res.Duplicate, ObjectKey: res.ObjectKey}, nil
}

func toMeta(req *ingestv1.UploadRequest) (segment.Meta, error) {
	var m segment.Meta
	if len(req.GetSha256()) != len(m.SHA256) {
		return m, errors.New("sha256: must be 32 bytes")
	}
	if err := req.GetStartTime().CheckValid(); err != nil {
		return m, errors.New("start_time: " + err.Error())
	}
	m.TenantID = req.GetTenantId()
	m.CameraID = req.GetCameraId()
	m.Seq = req.GetSeq()
	m.StartTime = req.GetStartTime().AsTime()
	m.Duration = time.Duration(req.GetDurationMs()) * time.Millisecond
	copy(m.SHA256[:], req.GetSha256())
	return m, nil
}

func (s *Server) toStatus(err error, m segment.Meta) error {
	switch {
	case errors.Is(err, ingest.ErrInvalid):
		s.results.WithLabelValues("invalid").Inc()
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, ingest.ErrConflict):
		s.results.WithLabelValues("conflict").Inc()
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		s.results.WithLabelValues("timeout").Inc()
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, context.Canceled):
		s.results.WithLabelValues("timeout").Inc()
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, ingest.ErrUnavailable):
		s.results.WithLabelValues("unavailable").Inc()
		s.log.Warn("storage unavailable", "camera", m.CameraID, "seq", m.Seq, "err", err)
		return status.Error(codes.Unavailable, err.Error())
	default:
		s.results.WithLabelValues("error").Inc()
		s.log.Error("upload failed", "camera", m.CameraID, "seq", m.Seq, "err", err)
		return status.Error(codes.Internal, "internal error")
	}
}
