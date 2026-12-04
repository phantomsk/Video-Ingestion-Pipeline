// Package verify checks end to end that every segment a camera recorded is
// stored, by joining the agents' ledgers and queues with the gateway's index
// and the object store.
//
// Each recorded segment ends up in exactly one bucket, checked in this order:
//
//	stored          the index has a row for it
//	pending         still in the agent's queue, not yet acknowledged
//	quarantined     the gateway refused it for good; kept aside, explained
//	policy_dropped  the queue was full; deleted on purpose, explained
//	lost            none of the above: a bug
//
// Independently of that, it counts problems that mean the system broke a
// promise: a row whose checksum differs from what the camera recorded, a
// sequence number recorded twice, two rows for one
// (camera, seq), and rows whose object is missing. Any of those, or any lost
// segment, fails the check. Orphan objects (stored but never indexed, which a
// gateway crash between PUT and INSERT leaves) and skipped sequence numbers
// (a camera that stopped mid-recording) are reported but expected.
package verify

import (
	"cmp"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/ledger"
	"github.com/phantomsk/video-ingestion-pipeline/internal/db"
	"github.com/phantomsk/video-ingestion-pipeline/internal/segment"
)

// Input is everything the check compares. Gather it in this order: ledgers,
// then queues, then index rows, then objects. Anything that moves forward
// while it is being gathered (a pending segment getting stored) then shows up
// in the later source, never in neither.
type Input struct {
	Ledger  []ledger.Record
	Pending []segment.Meta
	Rows    []db.Row
	Objects map[string]int64 // key → size, for the ledgers' camera prefixes
	// CorruptObjects lists object keys whose bytes did not match their
	// index checksum, when the caller downloaded them (verifier -deep).
	CorruptObjects []string
}

// Report is the result. Field names are the JSON keys the chaos harness reads.
type Report struct {
	Cameras  int `json:"cameras"`
	Recorded int `json:"recorded"`

	Stored        int `json:"stored"`
	Pending       int `json:"pending"`
	Quarantined   int `json:"quarantined"`
	PolicyDropped int `json:"policy_dropped"`
	Lost          int `json:"lost"`

	ChecksumMismatch int `json:"checksum_mismatch"`
	ReusedSeqs       int `json:"reused_seqs"`
	DuplicateRows    int `json:"duplicate_rows"`
	MissingObjects   int `json:"missing_objects"`
	CorruptObjects   int `json:"corrupt_objects"`

	OrphanObjects  int `json:"orphan_objects"`
	UnledgeredRows int `json:"unledgered_rows"`
	SkippedSeqs    int `json:"skipped_seqs"`

	// Examples holds up to maxExamples "camera/seq" (or object keys) per
	// non-zero problem, to start debugging from.
	Examples map[string][]string `json:"examples,omitempty"`
	OK       bool                `json:"ok"`
}

const maxExamples = 10

func (r *Report) example(kind, s string) {
	if r.Examples == nil {
		r.Examples = map[string][]string{}
	}
	if len(r.Examples[kind]) < maxExamples {
		r.Examples[kind] = append(r.Examples[kind], s)
	}
}

type key struct {
	camera string
	seq    uint64
}

func (k key) String() string { return fmt.Sprintf("%s/%d", k.camera, k.seq) }

// what the ledger says about one (camera, seq)
type fate struct {
	recorded    bool
	sha         string // from the recorded line
	quarantined bool
	dropped     bool
}

// Analyze compares the inputs.
func Analyze(in Input) Report {
	var r Report
	fates := map[key]*fate{}
	cameras := map[string]bool{}
	for _, rec := range in.Ledger {
		k := key{rec.Camera, rec.Seq}
		cameras[rec.Camera] = true
		f := fates[k]
		if f == nil {
			f = &fate{}
			fates[k] = f
		}
		switch rec.Status {
		case ledger.Recorded:
			// A camera writes one recorded line per seq (startup recovery
			// adds one only if it is missing), so a second line means the
			// number was handed out twice, whatever the bytes.
			if f.recorded {
				r.ReusedSeqs++
				r.example("reused_seqs", k.String())
				continue
			}
			f.recorded, f.sha = true, rec.SHA256
		case ledger.Quarantined:
			f.quarantined = true
		case ledger.DroppedPolicy:
			f.dropped = true
		}
	}
	r.Cameras = len(cameras)

	pending := map[key]bool{}
	for _, m := range in.Pending {
		pending[key{m.CameraID, m.Seq}] = true
	}

	rows := map[key]db.Row{}
	referenced := map[string]bool{}
	for _, row := range in.Rows {
		k := key{row.Meta.CameraID, row.Meta.Seq}
		if _, dup := rows[k]; dup {
			r.DuplicateRows++
			r.example("duplicate_rows", k.String())
		}
		rows[k] = row
		referenced[row.ObjectKey] = true
		if _, ok := in.Objects[row.ObjectKey]; !ok {
			r.MissingObjects++
			r.example("missing_objects", row.ObjectKey)
		}
		if f := fates[k]; f == nil || !f.recorded {
			r.UnledgeredRows++
		}
	}
	for objKey := range in.Objects {
		if !referenced[objKey] {
			r.OrphanObjects++
		}
	}
	r.CorruptObjects = len(in.CorruptObjects)
	for _, k := range in.CorruptObjects {
		r.example("corrupt_objects", k)
	}

	keys := make([]key, 0, len(fates))
	for k := range fates {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b key) int {
		if c := strings.Compare(a.camera, b.camera); c != 0 {
			return c
		}
		return cmp.Compare(a.seq, b.seq)
	})

	for _, k := range keys {
		f := fates[k]
		if !f.recorded {
			continue // quarantined at startup with no recorded line; counted below
		}
		r.Recorded++
		row, stored := rows[k]
		switch {
		case stored:
			r.Stored++
			if hex.EncodeToString(row.Meta.SHA256[:]) != f.sha {
				r.ChecksumMismatch++
				r.example("checksum_mismatch", k.String())
			}
		case pending[k]:
			r.Pending++
		case f.quarantined:
			r.Quarantined++
		case f.dropped:
			r.PolicyDropped++
		default:
			r.Lost++
			r.example("lost", k.String())
		}
	}
	for _, k := range keys {
		if f := fates[k]; !f.recorded && f.quarantined {
			r.Quarantined++
		}
	}
	r.SkippedSeqs = skipped(keys)

	r.OK = r.Lost == 0 && r.ChecksumMismatch == 0 && r.ReusedSeqs == 0 &&
		r.DuplicateRows == 0 && r.MissingObjects == 0 && r.CorruptObjects == 0
	return r
}

// skipped counts numbers inside each camera's range that the ledger never
// mentions. keys must be sorted by camera, then seq.
func skipped(keys []key) int {
	n := 0
	for i := 1; i < len(keys); i++ {
		if keys[i].camera == keys[i-1].camera {
			n += int(keys[i].seq - keys[i-1].seq - 1)
		}
	}
	return n
}

// String renders the report for a terminal.
func (r Report) String() string {
	var b strings.Builder
	verdict := "PASS"
	if !r.OK {
		verdict = "FAIL"
	}
	fmt.Fprintf(&b, "%s: %d cameras, %d segments recorded\n", verdict, r.Cameras, r.Recorded)
	line := func(name string, n int, note string) { fmt.Fprintf(&b, "  %-18s %8d  %s\n", name, n, note) }
	line("stored", r.Stored, "")
	line("pending", r.Pending, "still queued on the agent")
	line("quarantined", r.Quarantined, "refused by the gateway; kept aside")
	line("policy_dropped", r.PolicyDropped, "queue was full")
	line("lost", r.Lost, "must be 0")
	line("checksum_mismatch", r.ChecksumMismatch, "must be 0")
	line("reused_seqs", r.ReusedSeqs, "must be 0")
	line("duplicate_rows", r.DuplicateRows, "must be 0")
	line("missing_objects", r.MissingObjects, "must be 0")
	line("corrupt_objects", r.CorruptObjects, "must be 0 (checked with -deep)")
	line("orphan_objects", r.OrphanObjects, "stored but not indexed; expected after gateway crashes")
	line("unledgered_rows", r.UnledgeredRows, "indexed but not in a ledger read")
	line("skipped_seqs", r.SkippedSeqs, "numbers never recorded; expected after agent crashes")
	kinds := make([]string, 0, len(r.Examples))
	for k := range r.Examples {
		kinds = append(kinds, k)
	}
	slices.Sort(kinds)
	for _, k := range kinds {
		fmt.Fprintf(&b, "  e.g. %s: %s\n", k, strings.Join(r.Examples[k], ", "))
	}
	return b.String()
}
