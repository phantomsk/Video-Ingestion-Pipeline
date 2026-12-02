package objstore

import (
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

func testMeta() segment.Meta {
	return segment.Meta{
		TenantID:  "tenant-1",
		CameraID:  "cam-0007",
		Seq:       42,
		StartTime: time.Date(2026, 12, 2, 23, 59, 58, 123456789, time.FixedZone("EST", -5*3600)),
		Duration:  4 * time.Second,
		SHA256:    sha256.Sum256([]byte("segment bytes")),
		Size:      13,
	}
}

func TestKey(t *testing.T) {
	m := testMeta()
	// 23:59 EST is 04:59 UTC the next day: the prefix must use UTC.
	want := "tenant-1/cam-0007/2026/12/03/04/0000000042-" + hexPrefix(m.SHA256) + ".ts"
	if got := Key(m); got != want {
		t.Errorf("Key() = %q, want %q", got, want)
	}
}

func TestKeyChangesWithChecksum(t *testing.T) {
	a := testMeta()
	b := a
	b.SHA256 = sha256.Sum256([]byte("different bytes"))
	if Key(a) == Key(b) {
		t.Error("segments with the same (camera, seq) but different bytes must get different keys")
	}
}

func TestMetadataRoundTrip(t *testing.T) {
	m := testMeta()
	got, err := DecodeMetadata(EncodeMetadata(m), m.Size)
	if err != nil {
		t.Fatal(err)
	}
	if !got.StartTime.Equal(m.StartTime) {
		t.Errorf("StartTime = %v, want %v", got.StartTime, m.StartTime)
	}
	got.StartTime = m.StartTime
	if got != m {
		t.Errorf("round trip = %+v, want %+v", got, m)
	}
}

func TestDecodeMetadataRejectsDamage(t *testing.T) {
	for _, key := range []string{metaSeq, metaStartTime, metaDurationMS, metaSHA256, metaCamera} {
		t.Run(key, func(t *testing.T) {
			md := EncodeMetadata(testMeta())
			md[key] = "garbage!"
			if _, err := DecodeMetadata(md, 13); err == nil {
				t.Errorf("damaged %s: want error", key)
			}
		})
	}
}

func hexPrefix(sum [32]byte) string {
	const digits = "0123456789abcdef"
	var b strings.Builder
	for _, c := range sum[:6] {
		b.WriteByte(digits[c>>4])
		b.WriteByte(digits[c&0xf])
	}
	return b.String()
}
