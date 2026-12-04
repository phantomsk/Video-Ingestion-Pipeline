//go:build integration

// Package integration tests the gateway's write path end to end, over real
// gRPC, against real Postgres and SeaweedFS containers.
//
// Run with: make itest (needs a running Docker daemon).
package integration

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/phantomsk/video-ingestion-pipeline/gen/ingest/v1"
	"github.com/phantomsk/video-ingestion-pipeline/internal/db"
	"github.com/phantomsk/video-ingestion-pipeline/internal/gateway/ingest"
	"github.com/phantomsk/video-ingestion-pipeline/internal/gateway/server"
	"github.com/phantomsk/video-ingestion-pipeline/internal/objstore"
	"github.com/phantomsk/video-ingestion-pipeline/migrations"
)

const (
	postgresImage  = "postgres:18-alpine"
	seaweedfsImage = "chrislusf/seaweedfs:4.56"
	s3AccessKey    = "test-access-key"
	s3SecretKey    = "test-secret-key"
)

// env is one gateway wired to fresh containers.
type env struct {
	addr   string // gateway gRPC address
	pool   *pgxpool.Pool
	store  *objstore.Store
	index  *db.Index
	client ingestv1.IngestServiceClient
}

func setup(t *testing.T) *env {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	pg, err := tcpostgres.Run(ctx, postgresImage,
		tcpostgres.WithDatabase("vip"), tcpostgres.WithUsername("vip"), tcpostgres.WithPassword("vip"),
		tcpostgres.BasicWaitStrategies())
	testcontainers.CleanupContainer(t, pg)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	pgURL, err := pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}

	s3cfg := fmt.Sprintf(`{"identities":[{"name":"test","credentials":[{"accessKey":%q,"secretKey":%q}],"actions":["Admin","Read","Write","List","Tagging"]}]}`,
		s3AccessKey, s3SecretKey)
	sw, err := testcontainers.Run(ctx, seaweedfsImage,
		testcontainers.WithFiles(testcontainers.ContainerFile{
			Reader: strings.NewReader(s3cfg), ContainerFilePath: "/etc/seaweedfs/s3.json", FileMode: 0o644,
		}),
		testcontainers.WithCmd("server", "-dir=/data", "-s3", "-s3.config=/etc/seaweedfs/s3.json", "-master.volumeSizeLimitMB=256"),
		testcontainers.WithExposedPorts("8333/tcp", "9333/tcp"),
		// The S3 server logs that it started seconds before a volume server
		// can take writes; the first write then stalls while volumes are
		// created. Ready means the master can assign a file ID, which also
		// makes it create the first volumes.
		testcontainers.WithWaitStrategy(
			wait.ForHTTP("/dir/assign").WithPort("9333/tcp").
				WithResponseMatcher(func(body io.Reader) bool {
					b, _ := io.ReadAll(body)
					return strings.Contains(string(b), `"fid"`)
				}).
				WithStartupTimeout(2*time.Minute),
		),
	)
	testcontainers.CleanupContainer(t, sw)
	if err != nil {
		t.Fatalf("start seaweedfs: %v", err)
	}
	s3Endpoint, err := sw.PortEndpoint(ctx, "8333/tcp", "http")
	if err != nil {
		t.Fatal(err)
	}

	pool, err := db.Open(ctx, pgURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(ctx, pool, migrations.FS); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	store := objstore.New(objstore.Config{
		Endpoint: s3Endpoint, Region: "us-east-1", Bucket: "segments",
		AccessKey: s3AccessKey, SecretKey: s3SecretKey,
	})
	if err := store.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	index := db.NewIndex(pool)
	srv := server.New(ingest.New(store, index, log), prometheus.NewRegistry(), log)
	grpcSrv := grpc.NewServer(grpc.MaxRecvMsgSize(server.MaxRecvMsgSize), grpc.ChainUnaryInterceptor(srv.UnaryInterceptor()))
	ingestv1.RegisterIngestServiceServer(grpcSrv, srv)
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = grpcSrv.Serve(ln) }()
	t.Cleanup(grpcSrv.Stop)

	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(server.MaxRecvMsgSize)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return &env{addr: ln.Addr().String(), pool: pool, store: store, index: index, client: ingestv1.NewIngestServiceClient(conn)}
}

func request(camera string, seq uint64, data []byte) *ingestv1.UploadRequest {
	sum := sha256.Sum256(data)
	return &ingestv1.UploadRequest{
		TenantId:   "tenant-1",
		CameraId:   camera,
		Seq:        seq,
		StartTime:  timestamppb.New(time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC).Add(time.Duration(seq) * 4 * time.Second)),
		DurationMs: 4000,
		Sha256:     sum[:],
		Data:       data,
	}
}

// segmentBytes returns n pseudo-random bytes, distinct per seed.
func segmentBytes(seed byte, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*31) ^ seed
	}
	return b
}

func TestIngest(t *testing.T) {
	e := setup(t)
	ctx := context.Background()

	t.Run("migrations are idempotent", func(t *testing.T) {
		applied, err := db.Migrate(ctx, e.pool, migrations.FS)
		if err != nil || len(applied) != 0 {
			t.Errorf("second Migrate applied %v, err %v; want nothing", applied, err)
		}
	})

	// A realistic segment size, to exercise the 8 MiB message limits.
	data := segmentBytes(1, 800<<10)
	req := request("cam-0001", 1, data)
	var key string

	t.Run("new segment is stored in both places", func(t *testing.T) {
		resp, err := e.client.Upload(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.GetDuplicate() {
			t.Error("first upload reported as duplicate")
		}
		key = resp.GetObjectKey()
		if !strings.HasPrefix(key, "tenant-1/cam-0001/2026/12/02/10/0000000001-") {
			t.Errorf("object key = %q", key)
		}

		obj, err := e.store.Get(ctx, key)
		if err != nil {
			t.Fatalf("object not readable: %v", err)
		}
		if sha256.Sum256(obj.Data) != sha256.Sum256(data) {
			t.Error("stored bytes differ from uploaded bytes")
		}
		// SeaweedFS must keep user metadata intact: the reconciler (B7)
		// rebuilds index rows from it.
		if obj.Meta.CameraID != "cam-0001" || obj.Meta.Seq != 1 || obj.Meta.Duration != 4*time.Second ||
			!obj.Meta.StartTime.Equal(req.GetStartTime().AsTime()) || obj.Meta.SHA256 != sha256.Sum256(data) {
			t.Errorf("object metadata = %+v", obj.Meta)
		}

		stored, found, err := e.index.Lookup(ctx, "cam-0001", 1)
		if err != nil || !found || stored.ObjectKey != key {
			t.Errorf("index row = %+v found=%v err=%v", stored, found, err)
		}
	})

	t.Run("retry of the same segment is a duplicate", func(t *testing.T) {
		resp, err := e.client.Upload(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if !resp.GetDuplicate() || resp.GetObjectKey() != key {
			t.Errorf("resp = %v, want duplicate at %q", resp, key)
		}
	})

	t.Run("different bytes under the same key are rejected", func(t *testing.T) {
		_, err := e.client.Upload(ctx, request("cam-0001", 1, segmentBytes(2, 1000)))
		if status.Code(err) != codes.AlreadyExists {
			t.Errorf("code = %v, want AlreadyExists", status.Code(err))
		}
		obj, err := e.store.Get(ctx, key)
		if err != nil || sha256.Sum256(obj.Data) != sha256.Sum256(data) {
			t.Error("the stored segment was changed by a conflicting upload")
		}
	})

	t.Run("corrupted data is rejected", func(t *testing.T) {
		bad := request("cam-0001", 2, segmentBytes(3, 1000))
		bad.Data[0] ^= 0xff
		if _, err := e.client.Upload(ctx, bad); status.Code(err) != codes.InvalidArgument {
			t.Errorf("code = %v, want InvalidArgument", status.Code(err))
		}
		if _, found, _ := e.index.Lookup(ctx, "cam-0001", 2); found {
			t.Error("corrupted segment was indexed")
		}
	})

	t.Run("concurrent identical uploads store exactly one row", func(t *testing.T) {
		const n = 10
		race := request("cam-0002", 7, segmentBytes(4, 64<<10))
		var wg sync.WaitGroup
		var mu sync.Mutex
		var fresh, dup int
		for range n {
			wg.Go(func() {
				resp, err := e.client.Upload(ctx, race)
				mu.Lock()
				defer mu.Unlock()
				switch {
				case err != nil:
					t.Errorf("upload: %v", err)
				case resp.GetDuplicate():
					dup++
				default:
					fresh++
				}
			})
		}
		wg.Wait()
		if fresh != 1 || dup != n-1 {
			t.Errorf("new=%d duplicate=%d, want 1 and %d", fresh, dup, n-1)
		}
		var rows int
		if err := e.pool.QueryRow(ctx, "SELECT count(*) FROM segments WHERE camera_id = 'cam-0002'").Scan(&rows); err != nil || rows != 1 {
			t.Errorf("rows = %d (err %v), want 1", rows, err)
		}
	})

	t.Run("list returns newest first", func(t *testing.T) {
		for seq := uint64(10); seq < 13; seq++ {
			if _, err := e.client.Upload(ctx, request("cam-0003", seq, segmentBytes(byte(seq), 1000))); err != nil {
				t.Fatal(err)
			}
		}
		rows, err := e.index.List(ctx, "cam-0003", 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 2 || rows[0].Meta.Seq != 12 || rows[1].Meta.Seq != 11 {
			t.Errorf("List = %+v", rows)
		}
	})
}
