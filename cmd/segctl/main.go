// Command segctl lists and downloads stored segments, for checking the
// pipeline by hand.
//
//	segctl list -camera cam-0001 [-limit 20]
//	segctl get  -camera cam-0001 (-seq N | -latest) [-o file.ts]
//
// Defaults point at the local compose stack (make up), so it works with no
// configuration; set POSTGRES_URL, S3_ENDPOINT, S3_BUCKET, S3_ACCESS_KEY and
// S3_SECRET_KEY to point it elsewhere.
package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"os"
	"text/tabwriter"
	"time"

	"github.com/phantomsk/video-ingestion-pipeline/internal/db"
	"github.com/phantomsk/video-ingestion-pipeline/internal/objstore"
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

func usage() {
	fmt.Fprintln(os.Stderr, `usage:
  segctl list -camera ID [-limit N]
  segctl get  -camera ID (-seq N | -latest) [-o FILE]`)
	os.Exit(2)
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var err error
	switch os.Args[1] {
	case "list":
		err = list(ctx, os.Args[2:])
	case "get":
		err = get(ctx, os.Args[2:])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "segctl:", err)
		os.Exit(1)
	}
}

func openIndex(ctx context.Context) (*db.Index, func(), error) {
	pool, err := db.Open(ctx, env("POSTGRES_URL", defaultPostgresURL))
	if err != nil {
		return nil, nil, err
	}
	return db.NewIndex(pool), pool.Close, nil
}

func list(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("list", flag.ExitOnError)
	camera := fs.String("camera", "", "camera ID (required)")
	limit := fs.Int("limit", 20, "how many of the newest segments to show")
	_ = fs.Parse(args)
	if *camera == "" {
		usage()
	}
	index, closeIndex, err := openIndex(ctx)
	if err != nil {
		return err
	}
	defer closeIndex()
	rows, err := index.List(ctx, *camera, *limit)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return fmt.Errorf("no segments for camera %q", *camera)
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "SEQ\tSTART (UTC)\tDURATION\tSIZE\tSTORED AFTER END\tOBJECT KEY")
	for _, r := range rows {
		end := r.Meta.StartTime.Add(r.Meta.Duration)
		_, _ = fmt.Fprintf(w, "%d\t%s\t%s\t%d KiB\t%s\t%s\n",
			r.Meta.Seq, r.Meta.StartTime.UTC().Format("2006-01-02 15:04:05.000"), r.Meta.Duration,
			r.Meta.Size/1024, r.ReceivedAt.Sub(end).Round(time.Millisecond), r.ObjectKey)
	}
	return w.Flush()
}

func get(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("get", flag.ExitOnError)
	camera := fs.String("camera", "", "camera ID (required)")
	seq := fs.Uint64("seq", 0, "sequence number")
	latest := fs.Bool("latest", false, "fetch the newest segment instead of -seq")
	out := fs.String("o", "", "output file (default <camera>-<seq>.ts)")
	_ = fs.Parse(args)
	seqSet := false
	fs.Visit(func(f *flag.Flag) { seqSet = seqSet || f.Name == "seq" })
	if *camera == "" || seqSet == *latest {
		usage()
	}

	index, closeIndex, err := openIndex(ctx)
	if err != nil {
		return err
	}
	defer closeIndex()
	if *latest {
		rows, err := index.List(ctx, *camera, 1)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return fmt.Errorf("no segments for camera %q", *camera)
		}
		*seq = rows[0].Meta.Seq
	}
	stored, found, err := index.Lookup(ctx, *camera, *seq)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("segment %s/%d is not in the index", *camera, *seq)
	}

	store := objstore.New(objstore.Config{
		Endpoint:  env("S3_ENDPOINT", defaultS3Endpoint),
		Region:    env("S3_REGION", "us-east-1"),
		Bucket:    env("S3_BUCKET", "segments"),
		AccessKey: env("S3_ACCESS_KEY", defaultAccessKey),
		SecretKey: env("S3_SECRET_KEY", defaultSecretKey),
	})
	obj, err := store.Get(ctx, stored.ObjectKey)
	if err != nil {
		return err
	}
	if sha256.Sum256(obj.Data) != stored.SHA256 {
		return errors.New("downloaded bytes do not match the indexed sha256")
	}
	if *out == "" {
		*out = fmt.Sprintf("%s-%d.ts", *camera, *seq)
	}
	if err := os.WriteFile(*out, obj.Data, 0o600); err != nil {
		return err
	}
	fmt.Printf("wrote %s (%d KiB, sha256 verified, started %s UTC)\n",
		*out, len(obj.Data)/1024, obj.Meta.StartTime.UTC().Format("15:04:05.000"))
	return nil
}
