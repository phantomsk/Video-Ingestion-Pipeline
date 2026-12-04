package verify

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/ledger"
	"github.com/phantomsk/video-ingestion-pipeline/internal/db"
	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

func sum(seq uint64) [32]byte { return sha256.Sum256([]byte{byte(seq)}) }

func recorded(cam string, seq uint64) ledger.Record {
	s := sum(seq)
	return ledger.Record{Tenant: "t", Camera: cam, Seq: seq, SHA256: hex.EncodeToString(s[:]), Status: ledger.Recorded}
}

func with(r ledger.Record, st ledger.Status) ledger.Record { r.Status = st; return r }

func row(cam string, seq uint64) db.Row {
	return db.Row{Meta: segment.Meta{CameraID: cam, Seq: seq, SHA256: sum(seq)}, ObjectKey: objKey(cam, seq)}
}

func objKey(cam string, seq uint64) string { return "t/" + cam + "/" + string(rune('a'+seq)) }

// stored returns ledger lines, rows, and objects for segments stored correctly.
func stored(cam string, seqs ...uint64) ([]ledger.Record, []db.Row, map[string]int64) {
	objs := map[string]int64{}
	var recs []ledger.Record
	var rows []db.Row
	for _, s := range seqs {
		recs = append(recs, recorded(cam, s))
		rows = append(rows, row(cam, s))
		objs[objKey(cam, s)] = 1
	}
	return recs, rows, objs
}

func TestEverythingStoredPasses(t *testing.T) {
	recs, rows, objs := stored("cam-1", 0, 1, 2)
	r := Analyze(Input{Ledger: recs, Rows: rows, Objects: objs})
	if !r.OK || r.Stored != 3 || r.Recorded != 3 || r.Cameras != 1 {
		t.Errorf("report = %+v", r)
	}
	if !strings.HasPrefix(r.String(), "PASS") {
		t.Errorf("String() = %q", r.String())
	}
}

func TestExplainedOutcomesPass(t *testing.T) {
	recs, rows, objs := stored("cam-1", 0)
	recs = append(recs,
		recorded("cam-1", 1), // pending
		recorded("cam-1", 2), with(recorded("cam-1", 2), ledger.Quarantined),
		recorded("cam-1", 3), with(recorded("cam-1", 3), ledger.DroppedPolicy),
		// Dropped while its upload was in flight, and the upload won: stored.
		recorded("cam-1", 4), with(recorded("cam-1", 4), ledger.DroppedPolicy),
	)
	rows = append(rows, row("cam-1", 4))
	objs[objKey("cam-1", 4)] = 1
	// Seq 1 is still in the agent's queue.
	r := Analyze(Input{Ledger: recs, Rows: rows, Objects: objs, Pending: []segment.Meta{{CameraID: "cam-1", Seq: 1}}})
	if !r.OK || r.Stored != 2 || r.Pending != 1 || r.Quarantined != 1 || r.PolicyDropped != 1 || r.Lost != 0 {
		t.Errorf("report = %+v", r)
	}
}

func TestFailures(t *testing.T) {
	cases := map[string]struct {
		edit  func(in *Input)
		check func(r Report) bool
	}{
		"lost": {
			edit:  func(in *Input) { in.Ledger = append(in.Ledger, recorded("cam-1", 9)) },
			check: func(r Report) bool { return r.Lost == 1 && r.Examples["lost"][0] == "cam-1/9" },
		},
		"checksum mismatch": {
			edit:  func(in *Input) { in.Rows[0].Meta.SHA256[0] ^= 1 },
			check: func(r Report) bool { return r.ChecksumMismatch == 1 },
		},
		"reused seq": {
			edit: func(in *Input) {
				again := recorded("cam-1", 0)
				again.SHA256 = "ff"
				in.Ledger = append(in.Ledger, again)
			},
			check: func(r Report) bool { return r.ReusedSeqs == 1 },
		},
		"reused seq with identical bytes": {
			edit:  func(in *Input) { in.Ledger = append(in.Ledger, recorded("cam-1", 1)) },
			check: func(r Report) bool { return r.ReusedSeqs == 1 },
		},
		"duplicate row": {
			edit:  func(in *Input) { in.Rows = append(in.Rows, row("cam-1", 0)) },
			check: func(r Report) bool { return r.DuplicateRows == 1 },
		},
		"missing object": {
			edit:  func(in *Input) { delete(in.Objects, objKey("cam-1", 1)) },
			check: func(r Report) bool { return r.MissingObjects == 1 },
		},
		"corrupt object": {
			edit:  func(in *Input) { in.CorruptObjects = []string{objKey("cam-1", 1)} },
			check: func(r Report) bool { return r.CorruptObjects == 1 },
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			recs, rows, objs := stored("cam-1", 0, 1)
			in := Input{Ledger: recs, Rows: rows, Objects: objs}
			tc.edit(&in)
			r := Analyze(in)
			if r.OK || !tc.check(r) {
				t.Errorf("report = %+v", r)
			}
			if !strings.HasPrefix(r.String(), "FAIL") {
				t.Errorf("String() does not say FAIL")
			}
		})
	}
}

func TestInformationalCounts(t *testing.T) {
	recs, rows, objs := stored("cam-1", 0, 3)
	more, moreRows, moreObjs := stored("cam-2", 5, 6)
	recs = append(recs, more...)
	rows = append(rows, moreRows...)
	for k, v := range moreObjs {
		objs[k] = v
	}
	objs["t/cam-1/orphan"] = 1
	rows = append(rows, row("cam-1", 7)) // indexed, but not in the ledger read
	objs[objKey("cam-1", 7)] = 1
	r := Analyze(Input{Ledger: recs, Rows: rows, Objects: objs})
	if !r.OK || r.OrphanObjects != 1 || r.UnledgeredRows != 1 || r.SkippedSeqs != 2 || r.Cameras != 2 {
		t.Errorf("report = %+v", r)
	}
}
