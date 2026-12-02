package buildinfo

import (
	"runtime/debug"
	"testing"
)

func readerFor(settings ...debug.BuildSetting) func() (*debug.BuildInfo, bool) {
	return func() (*debug.BuildInfo, bool) {
		return &debug.BuildInfo{Settings: settings}, true
	}
}

func noBuildInfo() (*debug.BuildInfo, bool) { return nil, false }

func TestGet(t *testing.T) {
	tests := []struct {
		name       string
		commit     string
		read       func() (*debug.BuildInfo, bool)
		wantCommit string
	}{
		{
			name:       "ldflags commit wins over embedded revision",
			commit:     "abc1234",
			read:       readerFor(debug.BuildSetting{Key: "vcs.revision", Value: "ffffffffffffffff"}),
			wantCommit: "abc1234",
		},
		{
			name:       "falls back to embedded revision, shortened",
			read:       readerFor(debug.BuildSetting{Key: "vcs.revision", Value: "0123456789abcdef0123"}),
			wantCommit: "0123456789ab",
		},
		{
			name: "marks a modified working tree",
			read: readerFor(
				debug.BuildSetting{Key: "vcs.revision", Value: "0123456789ab"},
				debug.BuildSetting{Key: "vcs.modified", Value: "true"},
			),
			wantCommit: "0123456789ab-dirty",
		},
		{
			name:       "no build info at all",
			read:       noBuildInfo,
			wantCommit: "unknown",
		},
		{
			name:       "build info without a revision",
			read:       readerFor(),
			wantCommit: "unknown",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := get("v1.2.3", tt.commit, tt.read)
			if got.Commit != tt.wantCommit {
				t.Errorf("Commit = %q, want %q", got.Commit, tt.wantCommit)
			}
			if got.Version != "v1.2.3" {
				t.Errorf("Version = %q, want %q", got.Version, "v1.2.3")
			}
			if got.GoVersion == "" {
				t.Error("GoVersion is empty")
			}
		})
	}
}

func TestString(t *testing.T) {
	i := Info{Version: "v1.0.0", Commit: "abc", GoVersion: "go1.27"}
	if got, want := i.String(), "v1.0.0 (commit abc, go1.27)"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
}
