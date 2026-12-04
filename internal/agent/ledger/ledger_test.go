package ledger

import (
	"os"
	"path/filepath"
	"testing"
)

func rec(seq uint64, st Status) Record {
	return Record{Tenant: "tenant-1", Camera: "cam-0001", Seq: seq, SHA256: "ab", Size: 10, Status: st}
}

func TestAppendAndRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ledger.log")
	l, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for i, st := range []Status{Recorded, Recorded, DroppedPolicy} {
		if err := l.Append(rec(uint64(i), st)); err != nil {
			t.Fatal(err)
		}
	}
	_ = l.Close()

	// Reopening appends after the existing records.
	l, _ = Open(path)
	_ = l.Append(rec(3, Quarantined))
	_ = l.Close()

	got, err := Read(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 4 || got[2].Status != DroppedPolicy || got[3].Seq != 3 || got[3].Time.IsZero() {
		t.Errorf("Read = %+v", got)
	}
}

// A crash mid-append leaves a partial last line. Read ignores it, and Open
// removes it so the next record is not glued onto it.
func TestPartialLastLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ledger.log")
	l, _ := Open(path)
	_ = l.Append(rec(0, Recorded))
	_ = l.Close()
	f, _ := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	_, _ = f.WriteString(`{"camera":"cam-0001","seq":1,"sta`)
	_ = f.Close()

	got, err := Read(path)
	if err != nil || len(got) != 1 {
		t.Fatalf("Read with partial line = %d records, %v; want 1", len(got), err)
	}

	l, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	_ = l.Append(rec(1, Recorded))
	_ = l.Close()
	got, err = Read(path)
	if err != nil || len(got) != 2 || got[1].Seq != 1 {
		t.Fatalf("after reopen Read = %+v, %v", got, err)
	}
}

func TestPartialOnlyLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ledger.log")
	_ = os.WriteFile(path, []byte(`{"seq":`), 0o600)
	l, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	_ = l.Append(rec(0, Recorded))
	_ = l.Close()
	if got, err := Read(path); err != nil || len(got) != 1 {
		t.Fatalf("Read = %+v, %v", got, err)
	}
}

func TestDamagedLineIsAnError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ledger.log")
	_ = os.WriteFile(path, []byte("not json\n"), 0o600)
	if _, err := Read(path); err == nil {
		t.Error("Read accepted a damaged line")
	}
}
