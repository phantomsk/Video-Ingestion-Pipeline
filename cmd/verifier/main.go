// Command verifier checks that every segment the agents recorded is stored.
//
//	verifier [-state DIR] [-deep] [-json]
//
// It reads each camera's ledger and queue under -state, then the gateway's
// index and the object store, and prints what happened to every recorded
// segment (see package verify). Exit status: 0 if nothing is lost or
// inconsistent, 1 if something is, 2 if the check could not run.
//
// Defaults point at the local compose stack, like segctl; set POSTGRES_URL,
// S3_ENDPOINT, S3_BUCKET, S3_ACCESS_KEY and S3_SECRET_KEY to point elsewhere.
// For the agent in compose, whose state is in a Docker volume, use
// `make verify`.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/phantomsk/video-ingestion-pipeline/internal/buildinfo"
	"github.com/phantomsk/video-ingestion-pipeline/internal/db"
	"github.com/phantomsk/video-ingestion-pipeline/internal/objstore"
	"github.com/phantomsk/video-ingestion-pipeline/internal/verify"
)

// Local compose stack defaults (deploy/compose.yaml). Development only.
const (
	defaultPostgresURL = "postgres://vip:vip@localhost:15432/vip?sslmode=disable"
	defaultS3Endpoint  = "http://localhost:8333"
	defaultAccessKey   = "vip-access-key"
	defaultSecretKey   = "vip-secret-key-local-only"
)

func env(name, def string) string {
	if v, ok := os.LookupEnv(name); ok {
		return v
	}
	return def
}

func main() {
	stateDir := flag.String("state", env("AGENT_STATE_DIR", ".data/agent"), "agent state directory, one subdirectory per camera (AGENT_STATE_DIR)")
	deep := flag.Bool("deep", false, "also download every stored segment and check its bytes")
	asJSON := flag.Bool("json", false, "print the report as JSON")
	timeout := flag.Duration("timeout", 10*time.Minute, "give up after this long")
	version := flag.Bool("version", false, "print version and exit")
	flag.Parse()
	if *version {
		fmt.Println("verifier", buildinfo.Get())
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	report, err := run(ctx, *stateDir, *deep)
	if err != nil {
		fmt.Fprintln(os.Stderr, "verifier:", err)
		os.Exit(2)
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
	} else {
		fmt.Print(report)
	}
	if !report.OK {
		os.Exit(1)
	}
}

func run(ctx context.Context, stateDir string, deep bool) (verify.Report, error) {
	// Fail fast if the stack is not running, instead of retrying for the
	// whole -timeout.
	connCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	pool, err := db.Open(connCtx, env("POSTGRES_URL", defaultPostgresURL))
	if err != nil {
		return verify.Report{}, err
	}
	defer pool.Close()
	store := objstore.New(objstore.Config{
		Endpoint:  env("S3_ENDPOINT", defaultS3Endpoint),
		Region:    env("S3_REGION", "us-east-1"),
		Bucket:    env("S3_BUCKET", "segments"),
		AccessKey: env("S3_ACCESS_KEY", defaultAccessKey),
		SecretKey: env("S3_SECRET_KEY", defaultSecretKey),
	})
	in, err := verify.Gather(ctx, stateDir, db.NewIndex(pool), store, deep)
	if err != nil {
		return verify.Report{}, err
	}
	return verify.Analyze(in), nil
}
