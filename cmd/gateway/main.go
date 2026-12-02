// Command gateway accepts segment uploads from edge agents and stores them in
// object storage and the Postgres index.
//
// Every flag can also be set by the environment variable shown in -help.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	ingestv1 "github.com/phantomsk/video-ingestion-pipeline/gen/ingest/v1"
	"github.com/phantomsk/video-ingestion-pipeline/internal/buildinfo"
	"github.com/phantomsk/video-ingestion-pipeline/internal/db"
	"github.com/phantomsk/video-ingestion-pipeline/internal/gateway/ingest"
	"github.com/phantomsk/video-ingestion-pipeline/internal/gateway/server"
	"github.com/phantomsk/video-ingestion-pipeline/internal/metrics"
	"github.com/phantomsk/video-ingestion-pipeline/internal/objstore"
	"github.com/phantomsk/video-ingestion-pipeline/migrations"
)

type config struct {
	grpcAddr       string
	httpAddr       string
	postgresURL    string
	s3             objstore.Config
	startupTimeout time.Duration
	drainTimeout   time.Duration
}

func env(name, def string) string {
	if v, ok := os.LookupEnv(name); ok {
		return v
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
	flag.StringVar(&c.grpcAddr, "grpc-addr", env("GATEWAY_GRPC_ADDR", ":50051"), "gRPC listen address (GATEWAY_GRPC_ADDR)")
	flag.StringVar(&c.httpAddr, "http-addr", env("GATEWAY_HTTP_ADDR", ":2112"), "metrics and health listen address (GATEWAY_HTTP_ADDR)")
	flag.StringVar(&c.postgresURL, "postgres-url", env("POSTGRES_URL", "postgres://vip:vip@localhost:5432/vip?sslmode=disable"), "Postgres connection URL (POSTGRES_URL)")
	flag.StringVar(&c.s3.Endpoint, "s3-endpoint", env("S3_ENDPOINT", "http://localhost:8333"), "S3 endpoint; empty for AWS (S3_ENDPOINT)")
	flag.StringVar(&c.s3.Region, "s3-region", env("S3_REGION", "us-east-1"), "S3 region (S3_REGION)")
	flag.StringVar(&c.s3.Bucket, "s3-bucket", env("S3_BUCKET", "segments"), "bucket for segments (S3_BUCKET)")
	flag.DurationVar(&c.startupTimeout, "startup-timeout", envDuration("GATEWAY_STARTUP_TIMEOUT", time.Minute), "how long to wait for Postgres and S3 at startup (GATEWAY_STARTUP_TIMEOUT)")
	flag.DurationVar(&c.drainTimeout, "drain-timeout", envDuration("GATEWAY_DRAIN_TIMEOUT", 15*time.Second), "how long to let in-flight uploads finish on shutdown (GATEWAY_DRAIN_TIMEOUT)")
	version := flag.Bool("version", false, "print version and exit")
	flag.Parse()
	// Credentials come only from the environment, never flags, so they stay
	// out of process listings.
	c.s3.AccessKey = os.Getenv("S3_ACCESS_KEY")
	c.s3.SecretKey = os.Getenv("S3_SECRET_KEY")
	return c, *version
}

// healthcheck asks the running gateway's /healthz whether it is ready, for
// container healthchecks: the distroless image has no shell or curl. The
// address comes from GATEWAY_HTTP_ADDR, the same variable the server reads.
func healthcheck() int {
	_, port, err := net.SplitHostPort(env("GATEWAY_HTTP_ADDR", ":2112"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "healthcheck:", err)
		return 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort("127.0.0.1", port)+"/healthz", nil)
	if err != nil {
		fmt.Fprintln(os.Stderr, "healthcheck:", err)
		return 1
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		fmt.Fprintln(os.Stderr, "healthcheck:", err)
		return 1
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintln(os.Stderr, "healthcheck: status", resp.Status)
		return 1
	}
	return 0
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(healthcheck())
	}
	cfg, version := parseFlags()
	if version {
		fmt.Println("gateway", buildinfo.Get())
		return
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("component", "gateway")
	if err := run(cfg, log); err != nil {
		log.Error("gateway stopped", "err", err)
		os.Exit(1)
	}
}

func run(cfg config, log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	log.Info("starting", "build", buildinfo.Get().String(), "grpc_addr", cfg.grpcAddr, "http_addr", cfg.httpAddr)

	startCtx, cancel := context.WithTimeout(ctx, cfg.startupTimeout)
	defer cancel()
	pool, err := db.Open(startCtx, cfg.postgresURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	applied, err := db.Migrate(startCtx, pool, migrations.FS)
	if err != nil {
		return err
	}
	log.Info("database ready", "migrations_applied", applied)

	store := objstore.New(cfg.s3)
	if err := store.WaitReady(startCtx); err != nil {
		return err
	}
	log.Info("object storage ready", "bucket", store.Bucket())

	reg := metrics.NewRegistry("gateway")
	srv := server.New(ingest.New(store, db.NewIndex(pool), log), reg, log)

	httpSrv, err := metrics.Listen(ctx, cfg.httpAddr, reg, pool.Ping, log)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.httpAddr, err)
	}
	go httpSrv.Serve()

	grpcSrv := grpc.NewServer(
		grpc.MaxRecvMsgSize(server.MaxRecvMsgSize),
		grpc.ChainUnaryInterceptor(srv.UnaryInterceptor()),
		// Agents keep idle connections open with pings; accept them, but not
		// more often than every 10 s.
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
	)
	ingestv1.RegisterIngestServiceServer(grpcSrv, srv)
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.grpcAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.grpcAddr, err)
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- grpcSrv.Serve(ln) }()
	log.Info("serving")

	select {
	case err := <-serveErr:
		return fmt.Errorf("grpc server: %w", err)
	case <-ctx.Done():
	}

	log.Info("shutting down", "drain_timeout", cfg.drainTimeout)
	drained := make(chan struct{})
	go func() { grpcSrv.GracefulStop(); close(drained) }()
	select {
	case <-drained:
	case <-time.After(cfg.drainTimeout):
		log.Warn("drain timeout; cancelling in-flight uploads")
		grpcSrv.Stop()
	}
	shutCtx, cancelShut := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancelShut()
	if err := httpSrv.Shutdown(shutCtx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	log.Info("stopped")
	return nil
}
