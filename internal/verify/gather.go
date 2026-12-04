package verify

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/phantomsk/video-ingestion-pipeline/internal/agent"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/ledger"
	"github.com/phantomsk/video-ingestion-pipeline/internal/agent/queue"
	"github.com/phantomsk/video-ingestion-pipeline/internal/db"
	"github.com/phantomsk/video-ingestion-pipeline/internal/objstore"
)

// Index is the part of db.Index the verifier reads.
type Index interface {
	ListCameras(ctx context.Context, cameraIDs []string) ([]db.Row, error)
}

// Objects is the part of objstore.Store the verifier reads.
type Objects interface {
	List(ctx context.Context, prefix string) (map[string]int64, error)
	Get(ctx context.Context, key string) (objstore.Object, error)
}

// Gather reads every camera under stateDir (one subdirectory per camera, as
// the agent lays them out), then the index rows and objects for those
// cameras. With deep, it also downloads every indexed object and checks its
// bytes against the index checksum.
func Gather(ctx context.Context, stateDir string, index Index, objects Objects, deep bool) (Input, error) {
	var in Input
	ents, err := os.ReadDir(stateDir)
	if err != nil {
		return in, err
	}
	var dirs []string
	for _, e := range ents {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(stateDir, e.Name())
		recs, err := ledger.Read(filepath.Join(dir, agent.LedgerFile))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return in, err
		}
		in.Ledger = append(in.Ledger, recs...)
		dirs = append(dirs, dir)
	}
	if len(dirs) == 0 {
		return in, fmt.Errorf("no camera ledgers under %s", stateDir)
	}
	// Queues after ledgers: see Input.
	for _, dir := range dirs {
		pending, err := queue.ReadDir(dir)
		if err != nil {
			return in, err
		}
		in.Pending = append(in.Pending, pending...)
	}

	cameras := map[string]bool{}
	prefixes := map[string]bool{}
	for _, r := range in.Ledger {
		cameras[r.Camera] = true
		if r.Tenant != "" {
			prefixes[r.Tenant+"/"+r.Camera+"/"] = true
		}
	}
	ids := make([]string, 0, len(cameras))
	for c := range cameras {
		ids = append(ids, c)
	}
	if in.Rows, err = index.ListCameras(ctx, ids); err != nil {
		return in, fmt.Errorf("read index: %w", err)
	}

	in.Objects = map[string]int64{}
	for p := range prefixes {
		objs, err := objects.List(ctx, p)
		if err != nil {
			return in, err
		}
		for k, size := range objs {
			in.Objects[k] = size
		}
	}

	if deep {
		for _, row := range in.Rows {
			if _, ok := in.Objects[row.ObjectKey]; !ok {
				continue // reported as missing
			}
			obj, err := objects.Get(ctx, row.ObjectKey)
			if err != nil {
				return in, err
			}
			if sha256.Sum256(obj.Data) != row.Meta.SHA256 {
				in.CorruptObjects = append(in.CorruptObjects, row.ObjectKey)
			}
		}
	}
	return in, nil
}
