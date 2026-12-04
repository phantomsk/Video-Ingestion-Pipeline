//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	mrand "math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/queue"
	"github.com/phantomsk/video-ingestion-pipeline/internal/verify"
)

const crashCameras = 3

// TestAgentSurvivesKill9 is B2's acceptance test. It runs a real agent
// process against a real gateway, Postgres and SeaweedFS, kills it with
// SIGKILL at random moments (CRASH_KILLS times, default 50), restarting it
// each time, then lets it drain and runs the verifier. Nothing recorded may
// be lost and no sequence number may be used twice.
//
// Segments are 100 ms long so each run records and uploads several, and the
// kills land at every stage: mid-recording, mid-queue-write, mid-upload, and
// between an upload's acknowledgement and the queue delete.
func TestAgentSurvivesKill9(t *testing.T) {
	kills := 50
	if v := os.Getenv("CRASH_KILLS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("CRASH_KILLS=%q: %v", v, err)
		}
		kills = n
	}
	e := setup(t)
	work := t.TempDir()
	bin := buildAgent(t, work)
	segDir := writeLibrary(t, filepath.Join(work, "segments"))
	stateDir := filepath.Join(work, "state")
	logPath := filepath.Join(work, "agent.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = logFile.Close() }()
	t.Cleanup(func() {
		if t.Failed() {
			if b, err := os.ReadFile(logPath); err == nil {
				t.Logf("agent log (last 4 KiB):\n%s", tail(b, 4096))
			}
		}
	})

	start := func() *exec.Cmd {
		cmd := exec.CommandContext(t.Context(), bin,
			"-gateway", e.addr,
			"-http-addr", "127.0.0.1:0",
			"-cameras", strconv.Itoa(crashCameras),
			"-segments-dir", segDir,
			"-segment-duration", "100ms",
			"-state-dir", stateDir,
			"-retry-base", "10ms",
			"-retry-max", "200ms",
		)
		cmd.Stdout, cmd.Stderr = logFile, logFile
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd
	}

	for i := range kills {
		cmd := start()
		time.Sleep(time.Duration(50+mrand.IntN(1450)) * time.Millisecond)
		_ = cmd.Process.Kill() // SIGKILL: no cleanup runs
		_ = cmd.Wait()
		_, _ = fmt.Fprintf(logFile, "--- kill %d ---\n", i+1)
	}

	// Final run: let the agent catch up, then stop it gracefully at a moment
	// when every queue is empty, so the verifier can account for everything
	// as stored. A segment can finish between the check and the signal; then
	// try again.
	drained := false
	for attempt := 0; attempt < 5 && !drained; attempt++ {
		running := countLines(t, logPath, "cameras running")
		cmd := start()
		deadline := time.Now().Add(60 * time.Second)
		// Wait until the agent has installed its signal handler (it logs
		// "cameras running" after that); a SIGTERM before then kills it.
		for countLines(t, logPath, "cameras running") == running && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		for queued(t, stateDir) > 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		if err := cmd.Wait(); err != nil {
			t.Fatalf("agent exited with %v after SIGTERM", err)
		}
		drained = queued(t, stateDir) == 0
	}
	if !drained {
		t.Errorf("agent never drained its queues; %d segments still queued", queued(t, stateDir))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	in, err := verify.Gather(ctx, stateDir, e.index, e.store, true)
	if err != nil {
		t.Fatal(err)
	}
	r := verify.Analyze(in)
	t.Logf("after %d kills:\n%s", kills, r)
	if !r.OK {
		t.Error("verifier failed")
	}
	// unledgered_rows must be 0 too: every stored segment must be one the
	// ledger knows the camera recorded.
	if r.Lost != 0 || r.ReusedSeqs != 0 || r.ChecksumMismatch != 0 || r.Quarantined != 0 || r.Pending != 0 || r.UnledgeredRows != 0 {
		t.Errorf("lost=%d reused=%d mismatch=%d quarantined=%d pending=%d unledgered=%d; want all 0",
			r.Lost, r.ReusedSeqs, r.ChecksumMismatch, r.Quarantined, r.Pending, r.UnledgeredRows)
	}
	if r.Cameras != crashCameras || r.Stored < kills {
		t.Errorf("only %d segments stored from %d cameras; the test did not exercise much", r.Stored, r.Cameras)
	}
}

func buildAgent(t *testing.T, dir string) string {
	t.Helper()
	bin := filepath.Join(dir, "agent")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "go", "build", "-o", bin, "../../cmd/agent").CombinedOutput()
	if err != nil {
		t.Fatalf("build agent: %v\n%s", err, out)
	}
	return bin
}

// writeLibrary writes a few random "segments". The gateway stores bytes
// without parsing them, and random bytes make every library entry distinct.
func writeLibrary(t *testing.T, dir string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for i := range 6 {
		b := make([]byte, 32<<10+i*8<<10)
		_, _ = rand.Read(b)
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("seg_%03d.ts", i)), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func queued(t *testing.T, stateDir string) int {
	t.Helper()
	ents, err := os.ReadDir(stateDir)
	if err != nil {
		return 0
	}
	n := 0
	for _, e := range ents {
		q, err := queue.ReadDir(filepath.Join(stateDir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		n += len(q)
	}
	return n
}

func countLines(t *testing.T, path, substr string) int {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Count(b, []byte(substr))
}

func tail(b []byte, n int) []byte {
	if len(b) <= n {
		return b
	}
	b = b[len(b)-n:]
	if i := bytes.IndexByte(b, '\n'); i >= 0 {
		return b[i+1:]
	}
	return b
}
