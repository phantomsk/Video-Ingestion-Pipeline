// Package buildinfo reports which build of a binary is running.
//
// Version and Commit are set at link time by the Makefile:
//
//	go build -ldflags "-X .../internal/buildinfo.Version=v0.1.0 -X .../internal/buildinfo.Commit=abc1234"
//
// When they are not set (for example under `go run` or `go test`), Commit
// falls back to the VCS revision Go embeds in the binary, if any.
package buildinfo

import (
	"fmt"
	"runtime"
	"runtime/debug"
)

// Set by -ldflags at build time.
var (
	Version = "dev"
	Commit  = ""
)

// Info describes a build.
type Info struct {
	Version   string
	Commit    string
	GoVersion string
}

// Get returns the build information for the running binary.
func Get() Info {
	return get(Version, Commit, debug.ReadBuildInfo)
}

func get(version, commit string, read func() (*debug.BuildInfo, bool)) Info {
	if commit == "" {
		commit = vcsRevision(read)
	}
	if commit == "" {
		commit = "unknown"
	}
	return Info{Version: version, Commit: commit, GoVersion: runtime.Version()}
}

func vcsRevision(read func() (*debug.BuildInfo, bool)) string {
	bi, ok := read()
	if !ok {
		return ""
	}
	var rev string
	var dirty bool
	for _, s := range bi.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
		case "vcs.modified":
			dirty = s.Value == "true"
		}
	}
	if len(rev) > 12 {
		rev = rev[:12]
	}
	if rev != "" && dirty {
		rev += "-dirty"
	}
	return rev
}

// String formats the build information for --version output and logs.
func (i Info) String() string {
	return fmt.Sprintf("%s (commit %s, %s)", i.Version, i.Commit, i.GoVersion)
}
