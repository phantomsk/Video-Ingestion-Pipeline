// Package objstore stores segment bytes in an S3-compatible bucket.
//
// It speaks plain S3 through aws-sdk-go-v2, so the same code runs against
// SeaweedFS locally and AWS S3 in the cloud; only Config changes.
package objstore

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

// ContentType is the media type of MPEG-TS segments.
const ContentType = "video/mp2t"

// Key returns the object key for a segment:
//
//	{tenant}/{camera}/{yyyy}/{mm}/{dd}/{hh}/{seq:010}-{sha256[:12]}.ts
//
// The key is deterministic, so a retry writes the same key instead of
// leaving a second copy. The checksum suffix means a different segment that
// reuses (camera, seq) lands at a different key instead of overwriting the
// stored one. The UTC hour prefix lets the reconciler scan only recent hours.
func Key(m segment.Meta) string {
	t := m.StartTime.UTC()
	return fmt.Sprintf("%s/%s/%04d/%02d/%02d/%02d/%010d-%s.ts",
		m.TenantID, m.CameraID, t.Year(), t.Month(), t.Day(), t.Hour(),
		m.Seq, hex.EncodeToString(m.SHA256[:6]))
}

// User-metadata keys stored on each object. They let the reconciler rebuild
// a missing index row from the object alone.
const (
	metaTenant     = "tenant-id"
	metaCamera     = "camera-id"
	metaSeq        = "seq"
	metaStartTime  = "start-time"
	metaDurationMS = "duration-ms"
	metaSHA256     = "sha256"
)

// EncodeMetadata returns the S3 user metadata for m.
func EncodeMetadata(m segment.Meta) map[string]string {
	return map[string]string{
		metaTenant:     m.TenantID,
		metaCamera:     m.CameraID,
		metaSeq:        strconv.FormatUint(m.Seq, 10),
		metaStartTime:  m.StartTime.UTC().Format(time.RFC3339Nano),
		metaDurationMS: strconv.FormatInt(m.Duration.Milliseconds(), 10),
		metaSHA256:     hex.EncodeToString(m.SHA256[:]),
	}
}

// DecodeMetadata is the inverse of EncodeMetadata. size is the object size,
// which S3 reports separately from user metadata.
func DecodeMetadata(md map[string]string, size int64) (segment.Meta, error) {
	m := segment.Meta{TenantID: md[metaTenant], CameraID: md[metaCamera], Size: size}
	var err error
	if m.Seq, err = strconv.ParseUint(md[metaSeq], 10, 64); err != nil {
		return m, fmt.Errorf("metadata seq: %w", err)
	}
	if m.StartTime, err = time.Parse(time.RFC3339Nano, md[metaStartTime]); err != nil {
		return m, fmt.Errorf("metadata start-time: %w", err)
	}
	ms, err := strconv.ParseInt(md[metaDurationMS], 10, 64)
	if err != nil {
		return m, fmt.Errorf("metadata duration-ms: %w", err)
	}
	m.Duration = time.Duration(ms) * time.Millisecond
	sum, err := hex.DecodeString(md[metaSHA256])
	if err != nil || len(sum) != len(m.SHA256) {
		return m, fmt.Errorf("metadata sha256: want %d hex bytes", len(m.SHA256))
	}
	copy(m.SHA256[:], sum)
	return m, m.Validate()
}

// Config locates the bucket.
type Config struct {
	Endpoint  string // e.g. http://seaweedfs:8333; empty means AWS
	Region    string
	Bucket    string
	AccessKey string
	SecretKey string
}

// Store reads and writes segment objects in one bucket.
type Store struct {
	client *s3.Client
	bucket string
}

// New returns a Store. It does not contact the server; see WaitReady.
func New(cfg Config) *Store {
	awsCfg := aws.Config{
		Region:      cfg.Region,
		Credentials: credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, ""),
	}
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
			o.UsePathStyle = true
		}
		// Since early 2025 the SDK adds CRC checksums to every request by
		// default, which many S3-compatible servers reject. Send them only
		// when an operation requires them. Integrity is still checked end to
		// end: the gateway verifies every segment's SHA-256 before storing it.
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	return &Store{client: client, bucket: cfg.Bucket}
}

// Bucket returns the bucket name.
func (s *Store) Bucket() string { return s.bucket }

// EnsureBucket creates the bucket if it does not exist.
func (s *Store) EnsureBucket(ctx context.Context) error {
	if _, err := s.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: &s.bucket}); err == nil {
		return nil
	}
	_, err := s.client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &s.bucket})
	var owned *types.BucketAlreadyOwnedByYou
	var exists *types.BucketAlreadyExists
	if err == nil || errors.As(err, &owned) || errors.As(err, &exists) {
		return nil
	}
	return fmt.Errorf("create bucket %q: %w", s.bucket, err)
}

// probeKey is written and deleted by WaitReady. '.' is not allowed in tenant
// IDs, so it can never collide with a segment key.
const probeKey = ".probe/ready"

// probeWrite proves the bucket accepts writes. On SeaweedFS the first write
// to a bucket also creates its storage volumes, which takes seconds; doing it
// here keeps that delay out of the first real upload.
func (s *Store) probeWrite(ctx context.Context) error {
	body := []byte("ok")
	if _, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &s.bucket, Key: aws.String(probeKey),
		Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body))),
	}); err != nil {
		return fmt.Errorf("probe write: %w", err)
	}
	if _, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.bucket, Key: aws.String(probeKey)}); err != nil {
		return fmt.Errorf("probe delete: %w", err)
	}
	return nil
}

// WaitReady creates the bucket if needed and proves it accepts writes,
// retrying until it succeeds or ctx is done, so a gateway that starts before
// object storage waits instead of crashing or failing its first uploads.
func (s *Store) WaitReady(ctx context.Context) error {
	delay := 250 * time.Millisecond
	for {
		attemptCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := s.EnsureBucket(attemptCtx)
		if err == nil {
			err = s.probeWrite(attemptCtx)
		}
		cancel()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("object storage not ready: %w (last error: %w)", ctx.Err(), err)
		case <-time.After(delay):
		}
		delay = min(delay*2, 5*time.Second)
	}
}

// Put writes data at key with m as user metadata. Writing the same key again
// with the same bytes is harmless.
func (s *Store) Put(ctx context.Context, key string, data []byte, m segment.Meta) error {
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        &s.bucket,
		Key:           &key,
		Body:          bytes.NewReader(data),
		ContentLength: aws.Int64(int64(len(data))),
		ContentType:   aws.String(ContentType),
		Metadata:      EncodeMetadata(m),
	})
	if err != nil {
		return fmt.Errorf("put %s: %w", key, err)
	}
	return nil
}

// Object is a fetched segment.
type Object struct {
	Data []byte
	Meta segment.Meta
}

// Get fetches the object at key and decodes its metadata.
func (s *Store) Get(ctx context.Context, key string) (Object, error) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return Object{}, fmt.Errorf("get %s: %w", key, err)
	}
	defer func() { _ = out.Body.Close() }()
	data, err := io.ReadAll(out.Body)
	if err != nil {
		return Object{}, fmt.Errorf("read %s: %w", key, err)
	}
	meta, err := DecodeMetadata(out.Metadata, int64(len(data)))
	if err != nil {
		return Object{Data: data}, fmt.Errorf("object %s: %w", key, err)
	}
	return Object{Data: data, Meta: meta}, nil
}

// List returns the keys and sizes of every object whose key starts with
// prefix.
func (s *Store) List(ctx context.Context, prefix string) (map[string]int64, error) {
	out := map[string]int64{}
	p := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{Bucket: &s.bucket, Prefix: &prefix})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("list %s: %w", prefix, err)
		}
		for _, o := range page.Contents {
			out[aws.ToString(o.Key)] = aws.ToInt64(o.Size)
		}
	}
	return out, nil
}
