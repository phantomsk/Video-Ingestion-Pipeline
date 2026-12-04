// Command agent runs one or more edge cameras that record segments and upload
// them to a gateway.
//
// One process can run many cameras (-cameras N) sharing one gRPC connection;
// that is how the fleet simulator scales to hundreds of cameras without
// hundreds of processes. Every flag can also be set by the environment
// variable shown in -help.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	ingestv1 "github.com/phantomsk/video-ingestion-pipeline/gen/ingest/v1"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/source"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/uploader"
	"github.com/phantomsk/video-ingestion-pipeline/internal/buildinfo"
	"github.com/phantomsk/video-ingestion-pipeline/internal/metrics"
	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

type config struct {
	gatewayAddr     string
	httpAddr        string
	cameras         int
	cameraPrefix    string
	cameraOffset    int
	tenants         int
	segmentsDir     string
	segmentDuration time.Duration
	uploadTimeout   time.Duration
	stateDir        string
	queueMaxBytes   int64
	retryBase       time.Duration
	retryMax        time.Duration
}

func env(name, def string) string {
	if v, ok := os.LookupEnv(name); ok {
		return v
	}
	return def
}

func envInt(name string, def int) int {
	if v, ok := os.LookupEnv(name); ok {
		var n int
		if _, err := fmt.Sscan(v, &n); err == nil {
			return n
		}
	}
	return def
}

func envInt64(name string, def int64) int64 {
	if v, ok := os.LookupEnv(name); ok {
		var n int64
		if _, err := fmt.Sscan(v, &n); err == nil {
			return n
		}
	}
	return def
}

func envDuration(name string, def time.Duration) time.Duration {
	if v, ok := os.LookupEnv(name); ok {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

func parseFlags() (config, bool) {
	var c config
	flag.StringVar(&c.gatewayAddr, "gateway", env("AGENT_GATEWAY_ADDR", "localhost:50051"), "gateway gRPC address (AGENT_GATEWAY_ADDR)")
	flag.StringVar(&c.httpAddr, "http-addr", env("AGENT_HTTP_ADDR", ":2113"), "metrics and health listen address (AGENT_HTTP_ADDR)")
	flag.IntVar(&c.cameras, "cameras", envInt("AGENT_CAMERAS", 1), "number of cameras to run (AGENT_CAMERAS)")
	flag.StringVar(&c.cameraPrefix, "camera-prefix", env("AGENT_CAMERA_PREFIX", "cam"), "camera ID prefix; IDs are <prefix>-NNNN (AGENT_CAMERA_PREFIX)")
	flag.IntVar(&c.cameraOffset, "camera-offset", envInt("AGENT_CAMERA_OFFSET", 0), "number of the first camera, so several agents get distinct IDs (AGENT_CAMERA_OFFSET)")
	flag.IntVar(&c.tenants, "tenants", envInt("AGENT_TENANTS", 1), "cameras are spread round-robin over this many tenants (AGENT_TENANTS)")
	flag.StringVar(&c.segmentsDir, "segments-dir", env("AGENT_SEGMENTS_DIR", "testdata/segments"), "pre-cut .ts segments for synthetic cameras (AGENT_SEGMENTS_DIR)")
	flag.DurationVar(&c.segmentDuration, "segment-duration", envDuration("AGENT_SEGMENT_DURATION", 4*time.Second), "length of each segment (AGENT_SEGMENT_DURATION)")
	flag.DurationVar(&c.uploadTimeout, "upload-timeout", envDuration("AGENT_UPLOAD_TIMEOUT", 10*time.Second), "deadline for one Upload call (AGENT_UPLOAD_TIMEOUT)")
	flag.StringVar(&c.stateDir, "state-dir", env("AGENT_STATE_DIR", ".data/agent"), "directory for each camera's queue, ledger, and sequence counter (AGENT_STATE_DIR)")
	flag.Int64Var(&c.queueMaxBytes, "queue-max-bytes", envInt64("AGENT_QUEUE_MAX_BYTES", 1<<30), "per-camera queue limit; beyond it the oldest segments are dropped (AGENT_QUEUE_MAX_BYTES)")
	flag.DurationVar(&c.retryBase, "retry-base", envDuration("AGENT_RETRY_BASE", uploader.DefaultBackoff.Base), "first retry backoff ceiling (AGENT_RETRY_BASE)")
	flag.DurationVar(&c.retryMax, "retry-max", envDuration("AGENT_RETRY_MAX", uploader.DefaultBackoff.Max), "largest retry backoff (AGENT_RETRY_MAX)")
	version := flag.Bool("version", false, "print version and exit")
	flag.Parse()
	return c, *version
}

func (c config) validate() error {
	if c.cameras < 1 {
		return fmt.Errorf("-cameras must be at least 1, got %d", c.cameras)
	}
	if c.tenants < 1 {
		return fmt.Errorf("-tenants must be at least 1, got %d", c.tenants)
	}
	if c.cameraOffset < 0 {
		return fmt.Errorf("-camera-offset must not be negative, got %d", c.cameraOffset)
	}
	if c.queueMaxBytes < segment.MaxObjectSize {
		return fmt.Errorf("-queue-max-bytes must be at least %d (one maximum-size segment), got %d", segment.MaxObjectSize, c.queueMaxBytes)
	}
	if c.retryBase <= 0 || c.retryMax < c.retryBase {
		return fmt.Errorf("need 0 < -retry-base <= -retry-max, got %v and %v", c.retryBase, c.retryMax)
	}
	if c.stateDir == "" {
		return errors.New("-state-dir is required")
	}
	if id := cameraID(c.cameraPrefix, c.cameraOffset+c.cameras-1); !segment.ValidID(id) {
		return fmt.Errorf("-camera-prefix %q makes invalid camera IDs like %q", c.cameraPrefix, id)
	}
	return nil
}

func cameraID(prefix string, n int) string { return fmt.Sprintf("%s-%04d", prefix, n) }

func main() {
	cfg, version := parseFlags()
	if version {
		fmt.Println("agent", buildinfo.Get())
		return
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("component", "agent")
	if err := run(cfg, log); err != nil {
		log.Error("agent stopped", "err", err)
		os.Exit(1)
	}
}

func run(cfg config, log *slog.Logger) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	log.Info("starting", "build", buildinfo.Get().String(), "gateway", cfg.gatewayAddr, "cameras", cfg.cameras,
		"tenants", cfg.tenants, "state_dir", cfg.stateDir, "queue_max_bytes", cfg.queueMaxBytes)

	lib, err := source.LoadLibrary(cfg.segmentsDir)
	if err != nil {
		return err
	}

	// grpc.NewClient connects lazily and reconnects on its own, so the agent
	// can start before the gateway does.
	conn, err := grpc.NewClient(cfg.gatewayAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(segment.MaxObjectSize+1<<20)),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 30 * time.Second, Timeout: 10 * time.Second, PermitWithoutStream: true}),
	)
	if err != nil {
		return fmt.Errorf("gateway client: %w", err)
	}
	defer func() { _ = conn.Close() }()
	client := ingestv1.NewIngestServiceClient(conn)

	reg := metrics.NewRegistry("agent")
	m := agent.NewMetrics(reg)
	httpSrv, err := metrics.Listen(ctx, cfg.httpAddr, reg, nil, log)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.httpAddr, err)
	}
	go httpSrv.Serve()

	now := time.Now()
	var wg sync.WaitGroup
	errs := make(chan error, cfg.cameras)
	for i := range cfg.cameras {
		n := cfg.cameraOffset + i
		id := cameraID(cfg.cameraPrefix, n)
		src, err := source.NewSynthetic(lib, id, cfg.segmentDuration, now)
		if err != nil {
			return err
		}
		cam := &agent.Camera{
			TenantID:      fmt.Sprintf("tenant-%d", n%cfg.tenants+1),
			CameraID:      id,
			Source:        src,
			Client:        client,
			StateDir:      filepath.Join(cfg.stateDir, id),
			QueueMaxBytes: cfg.queueMaxBytes,
			UploadTimeout: cfg.uploadTimeout,
			Backoff:       uploader.Backoff{Base: cfg.retryBase, Max: cfg.retryMax},
			Metrics:       m,
			Log:           log,
		}
		wg.Go(func() {
			if err := cam.Run(ctx); err != nil {
				errs <- fmt.Errorf("camera %s: %w", id, err)
				stop()
			}
		})
	}
	log.Info("cameras running", "first_camera", cameraID(cfg.cameraPrefix, cfg.cameraOffset), "segments_in_library", lib.Len())

	<-ctx.Done()
	log.Info("shutting down")
	wg.Wait()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
	close(errs)
	if err := <-errs; err != nil {
		return err
	}
	log.Info("stopped")
	return nil
}
