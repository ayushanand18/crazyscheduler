package backends

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/ayushanand18/crazyscheduler/pkg/scheduler/types"
)

type diskSchedulerBackend struct {
	pendingDir string
	claimedDir string
}

func NewDiskSchedulerBackend(storageDir string) (types.SchedulerBackend, error) {
	pendingDir := filepath.Join(storageDir, "pending")
	claimedDir := filepath.Join(storageDir, "claimed")

	for _, dir := range []string{pendingDir, claimedDir} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return nil, fmt.Errorf("scheduler disk: mkdir %s: %w", dir, err)
		}
	}

	b := &diskSchedulerBackend{
		pendingDir: pendingDir,
		claimedDir: claimedDir,
	}

	// move any claimed-but-not-delivered items back to pending after a crash
	if err := b.recoverClaimed(); err != nil {
		return nil, fmt.Errorf("scheduler disk: recover claimed: %w", err)
	}

	return b, nil
}

// recoverClaimed moves any leftover claimed files back to pending after a crash.
func (b *diskSchedulerBackend) recoverClaimed() error {
	entries, err := os.ReadDir(b.claimedDir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		src := filepath.Join(b.claimedDir, e.Name())
		dst := filepath.Join(b.pendingDir, e.Name())
		_ = os.Rename(src, dst)
	}
	return nil
}

func (b *diskSchedulerBackend) Add(_ context.Context, item types.ScheduledItem) error {
	data, err := json.Marshal(item)
	if err != nil {
		return err
	}

	// filename encodes the scheduled time for sorting during PopDue
	name := fmt.Sprintf("%020d_%s.json", item.ScheduledAt.UnixNano(), item.ID)
	path := filepath.Join(b.pendingDir, name)

	return os.WriteFile(path, data, 0644)
}

func (b *diskSchedulerBackend) PopDue(_ context.Context, now time.Time, limit int) ([]types.ScheduledItem, error) {
	entries, err := os.ReadDir(b.pendingDir)
	if err != nil {
		return nil, err
	}

	nowNs := now.UnixNano()
	items := make([]types.ScheduledItem, 0, limit)

	for _, e := range entries {
		if e.IsDir() || len(items) >= limit {
			break
		}

		name := e.Name()
		ts, parseErr := parseTimestampFromFilename(name)
		if parseErr != nil || ts > nowNs {
			continue
		}

		src := filepath.Join(b.pendingDir, name)
		dst := filepath.Join(b.claimedDir, name)

		// atomic claim via rename
		if err := os.Rename(src, dst); err != nil {
			continue
		}

		data, readErr := os.ReadFile(dst)
		if readErr != nil {
			continue
		}

		var item types.ScheduledItem
		if jsonErr := json.Unmarshal(data, &item); jsonErr != nil {
			continue
		}

		items = append(items, item)

		// delete claimed file after successful decode — caller enqueues and we
		// never need it again. If enqueue fails the item is simply dropped
		// (at-most-once guarantee matching the queue's own model).
		_ = os.Remove(dst)
	}

	return items, nil
}

func (b *diskSchedulerBackend) Close() {}

func parseTimestampFromFilename(name string) (int64, error) {
	// filename format: {20-digit-unix-ns}_{uuid}.json
	base := strings.TrimSuffix(name, ".json")
	parts := strings.SplitN(base, "_", 2)
	if len(parts) < 2 {
		return 0, fmt.Errorf("unexpected filename: %s", name)
	}
	return strconv.ParseInt(parts[0], 10, 64)
}
