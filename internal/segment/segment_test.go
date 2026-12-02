package segment

import (
	"strings"
	"testing"
	"time"
)

func TestValidID(t *testing.T) {
	valid := []string{"a", "cam-0001", "tenant_1", strings.Repeat("a", MaxIDLen)}
	invalid := []string{"", "Cam", "cam/1", "..", "cam 1", "cam.1", "cäm", strings.Repeat("a", MaxIDLen+1)}
	for _, s := range valid {
		if !ValidID(s) {
			t.Errorf("ValidID(%q) = false, want true", s)
		}
	}
	for _, s := range invalid {
		if ValidID(s) {
			t.Errorf("ValidID(%q) = true, want false", s)
		}
	}
}

func validMeta() Meta {
	return Meta{
		TenantID:  "tenant-1",
		CameraID:  "cam-0001",
		Seq:       42,
		StartTime: time.Date(2026, 12, 2, 15, 4, 5, 0, time.UTC),
		Duration:  4 * time.Second,
		Size:      1000,
	}
}

func TestValidate(t *testing.T) {
	if err := validMeta().Validate(); err != nil {
		t.Fatalf("valid meta: %v", err)
	}
	tests := []struct {
		name    string
		mutate  func(*Meta)
		wantErr string
	}{
		{"bad tenant", func(m *Meta) { m.TenantID = "T" }, "tenant_id"},
		{"bad camera", func(m *Meta) { m.CameraID = "../x" }, "camera_id"},
		{"seq too large", func(m *Meta) { m.Seq = MaxSeq + 1 }, "seq"},
		{"zero start", func(m *Meta) { m.StartTime = time.Time{} }, "start_time"},
		{"zero duration", func(m *Meta) { m.Duration = 0 }, "duration"},
		{"long duration", func(m *Meta) { m.Duration = 2 * time.Minute }, "duration"},
		{"empty", func(m *Meta) { m.Size = 0 }, "size"},
		{"too big", func(m *Meta) { m.Size = MaxObjectSize + 1 }, "size"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := validMeta()
			tt.mutate(&m)
			err := m.Validate()
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("Validate() = %v, want error mentioning %q", err, tt.wantErr)
			}
		})
	}
}
