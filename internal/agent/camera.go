// Package agent runs edge cameras. Each camera records segments into a
// durable on-disk queue and uploads them from it, so a gateway outage or an
// agent crash delays segments instead of losing them.
//
// Per camera, under its state directory:
//
//	next_seq      the next sequence number (package seqstore)
//	ledger.log    every segment recorded, dropped, or quarantined (package ledger)
//	queue/ tmp/ quarantine/   segments waiting for upload (package queue)
//	lock          held while the camera runs, so two processes can't share the directory
//
// Recording a segment: reserve its seq (saved to disk first), record it,
// write it durably to the queue, add a "recorded" line to the ledger, and
// only then let the uploader see it. A crash before the queue write loses
// only a segment that was still being recorded, and its seq is simply
// skipped. A crash between the queue write and the ledger line is repaired at
// startup, which is safe because the uploader cannot have sent it yet.
package agent

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/ledger"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/queue"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/seqstore"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/source"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/uploader"
	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

// File names inside a camera's state directory.
const (
	SeqFile    = "next_seq"
	LedgerFile = "ledger.log"
	lockFile   = "lock"
)

// Metrics are shared by every camera in the process. They carry no camera
// label, so 300 cameras don't create 300 series per metric.
type Metrics struct {
	Upload   *uploader.Metrics
	cameras  prometheus.Gauge
	recorded prometheus.Counter
	dropped  prometheus.Counter

	mu     sync.Mutex
	queues map[*queue.Queue]struct{}
}

// NewMetrics registers agent metrics on reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Upload: uploader.NewMetrics(reg),
		cameras: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "vip_agent_cameras",
			Help: "Cameras running in this process.",
		}),
		recorded: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "vip_agent_segments_recorded_total",
			Help: "Segments recorded and durably queued.",
		}),
		dropped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "vip_agent_segments_dropped_total",
			Help: "Queued segments deleted unsent because the queue reached its size limit.",
		}),
		queues: map[*queue.Queue]struct{}{},
	}
	segments := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "vip_agent_queue_segments",
		Help: "Segments waiting for upload, over all cameras.",
	}, func() float64 { n, _ := m.queueTotals(); return float64(n) })
	bytes := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "vip_agent_queue_bytes",
		Help: "Bytes waiting for upload, over all cameras.",
	}, func() float64 { _, b := m.queueTotals(); return float64(b) })
	reg.MustRegister(m.cameras, m.recorded, m.dropped, segments, bytes)
	return m
}

func (m *Metrics) queueTotals() (n int, b int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for q := range m.queues {
		n += q.Len()
		b += q.Bytes()
	}
	return n, b
}

func (m *Metrics) track(q *queue.Queue, on bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if on {
		m.queues[q] = struct{}{}
	} else {
		delete(m.queues, q)
	}
}

// Camera records from a Source into its queue and uploads from the queue.
type Camera struct {
	TenantID string
	CameraID string
	Source   source.Source
	Client   uploader.Client
	// StateDir holds this camera's sequence counter, ledger, and queue. It
	// must be on a local disk and used by one camera only.
	StateDir string
	// QueueMaxBytes caps the queue. When a new segment would exceed it, the
	// oldest queued segments are dropped and the drop is recorded in the
	// ledger. Must be at least segment.MaxObjectSize.
	QueueMaxBytes int64
	UploadTimeout time.Duration
	Backoff       uploader.Backoff
	Metrics       *Metrics
	Log           *slog.Logger
}

// Run records and uploads until ctx is done, then returns nil. It returns an
// error if the state directory cannot be opened or written, or if the source
// fails.
func (c *Camera) Run(ctx context.Context) error {
	if c.QueueMaxBytes < segment.MaxObjectSize {
		return fmt.Errorf("queue limit %d is below the maximum segment size %d", c.QueueMaxBytes, segment.MaxObjectSize)
	}
	log := c.Log.With("camera", c.CameraID)
	if err := os.MkdirAll(c.StateDir, 0o700); err != nil {
		return err
	}
	unlock, err := lockDir(c.StateDir)
	if err != nil {
		return err
	}
	defer unlock()

	seqs, err := seqstore.Open(filepath.Join(c.StateDir, SeqFile))
	if err != nil {
		return err
	}
	led, err := ledger.Open(filepath.Join(c.StateDir, LedgerFile))
	if err != nil {
		return err
	}
	defer func() { _ = led.Close() }()
	q, damaged, err := queue.Open(c.StateDir)
	if err != nil {
		return err
	}
	if err := c.recover(log, seqs, led, q, damaged); err != nil {
		return fmt.Errorf("recover state: %w", err)
	}

	c.Metrics.cameras.Inc()
	defer c.Metrics.cameras.Dec()
	c.Metrics.track(q, true)
	defer c.Metrics.track(q, false)

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	up := &uploader.Uploader{
		Queue: q, Ledger: led, Client: c.Client, Timeout: c.UploadTimeout,
		Backoff: c.Backoff, Metrics: c.Metrics.Upload, Log: log,
	}
	upDone := make(chan struct{})
	go func() {
		defer close(upDone)
		if err := up.Run(ctx); err != nil {
			cancel(fmt.Errorf("uploader: %w", err))
		}
	}()

	err = c.record(ctx, log, seqs, led, q)
	cancel(err)
	<-upDone
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return nil
}

// recover makes the ledger and counter consistent with the queue after a
// crash.
func (c *Camera) recover(log *slog.Logger, seqs *seqstore.Store, led *ledger.Ledger, q *queue.Queue, damaged []queue.Damaged) error {
	recs, err := ledger.Read(filepath.Join(c.StateDir, LedgerFile))
	if err != nil {
		return err
	}
	inLedger := make(map[uint64]bool, len(recs))
	var next uint64
	for _, r := range recs {
		inLedger[r.Seq] = true
		next = max(next, r.Seq+1)
	}
	for _, d := range damaged {
		log.Error("queued segment was damaged; quarantined", "seq", d.Seq, "reason", d.Reason)
		c.Metrics.Upload.Quarantined("damaged")
		if err := led.Append(ledger.Record{
			Tenant: c.TenantID, Camera: c.CameraID, Seq: d.Seq, Status: ledger.Quarantined, Reason: "damaged: " + d.Reason,
		}); err != nil {
			return err
		}
		next = max(next, d.Seq+1)
	}
	for _, m := range q.Entries() {
		next = max(next, m.Seq+1)
		if inLedger[m.Seq] {
			continue
		}
		// Crashed after queueing, before the ledger line.
		if err := led.Append(recordedLine(m)); err != nil {
			return err
		}
	}
	if next > seqs.Next() {
		log.Warn("sequence counter was behind the queue or ledger; raised", "from", seqs.Next(), "to", next)
	}
	if err := seqs.Raise(next); err != nil {
		return err
	}
	log.Info("camera state loaded", "next_seq", seqs.Next(), "queued", q.Len(), "queued_bytes", q.Bytes())
	return nil
}

func recordedLine(m segment.Meta) ledger.Record {
	return ledger.Record{
		Tenant: m.TenantID, Camera: m.CameraID, Seq: m.Seq,
		SHA256: fmt.Sprintf("%x", m.SHA256), Size: m.Size, Status: ledger.Recorded,
	}
}

func (c *Camera) record(ctx context.Context, log *slog.Logger, seqs *seqstore.Store, led *ledger.Ledger, q *queue.Queue) error {
	for {
		// The number is saved before recording starts. If we stop or crash
		// while recording, it is skipped, never reused.
		seq, err := seqs.Reserve()
		if err != nil {
			return err
		}
		rec, err := c.Source.Next(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		m := segment.Meta{
			TenantID: c.TenantID, CameraID: c.CameraID, Seq: seq,
			StartTime: rec.StartTime, Duration: rec.Duration,
			SHA256: sha256.Sum256(rec.Data), Size: int64(len(rec.Data)),
		}
		if err := m.Validate(); err != nil {
			return fmt.Errorf("source produced an invalid segment: %w", err)
		}
		if err := c.makeRoom(log, led, q, m.Size); err != nil {
			return err
		}
		// The ledger line is written once the segment is durable, but before
		// the uploader can see it: otherwise the uploader could send and
		// delete it, and a crash before the line would leave a stored
		// segment the ledger never mentions.
		if err := q.Append(m, rec.Data, func() error { return led.Append(recordedLine(m)) }); err != nil {
			return fmt.Errorf("queue seq %d: %w", seq, err)
		}
		c.Metrics.recorded.Inc()
	}
}

// makeRoom drops the oldest queued segments until size more bytes fit. Each
// drop is written to the ledger before the files are deleted, so a crash in
// between leaves the segment explained rather than lost.
func (c *Camera) makeRoom(log *slog.Logger, led *ledger.Ledger, q *queue.Queue, size int64) error {
	for q.Bytes()+size > c.QueueMaxBytes {
		m, ok := q.Oldest()
		if !ok {
			return nil
		}
		log.Warn("queue full; dropping oldest segment", "seq", m.Seq, "queued_bytes", q.Bytes(), "limit", c.QueueMaxBytes)
		r := recordedLine(m)
		r.Status = ledger.DroppedPolicy
		r.Reason = "queue_full"
		if err := led.Append(r); err != nil {
			return err
		}
		if err := q.Remove(m.Seq); err != nil {
			return err
		}
		c.Metrics.dropped.Inc()
	}
	return nil
}

// lockDir takes an exclusive lock on dir, so a second process (or camera)
// configured with the same directory fails instead of reusing its sequence
// numbers. The OS releases the lock when the process exits, even on kill -9.
func lockDir(dir string) (unlock func(), err error) {
	f, err := os.OpenFile(filepath.Join(dir, lockFile), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("state directory %s is in use by another camera or process: %w", dir, err)
	}
	return func() { _ = f.Close() }, nil
}
