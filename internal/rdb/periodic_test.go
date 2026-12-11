package rdb

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/kenshin579/chronos-go/internal/base"
	"github.com/kenshin579/chronos-go/internal/testutil"
)

func TestEnqueuePeriodic_DedupsSameTrigger(t *testing.T) {
	client := testutil.NewRedis(t)
	r := NewRDB(client, base.DefaultKeys)
	ctx := context.Background()

	msg := &base.TaskMessage{ID: "job:1:1700000000", Kind: "job", Payload: []byte("{}"), Queue: "default"}
	triggerID := "job:1:1700000000"

	// First enqueue for this trigger succeeds.
	if err := r.EnqueuePeriodic(ctx, msg, triggerID, time.Minute); err != nil {
		t.Fatalf("first: %v", err)
	}
	// Second enqueue for the SAME trigger (e.g. a split-brain second leader) is rejected.
	if err := r.EnqueuePeriodic(ctx, msg, triggerID, time.Minute); !errors.Is(err, ErrDuplicateTask) {
		t.Fatalf("second: err=%v, want ErrDuplicateTask", err)
	}
	// Exactly one stream entry.
	if n, _ := client.XLen(ctx, base.StreamKey("default")).Result(); n != 1 {
		t.Errorf("stream len = %d, want 1", n)
	}
	// The dedup key is NOT this task's UniqueKey, so Done must not release it
	// (it expires by TTL only).
	if msg.UniqueKey != "" {
		t.Errorf("periodic dedup must not set UniqueKey, got %q", msg.UniqueKey)
	}
}

func TestLastFired_RoundTrip(t *testing.T) {
	client := testutil.NewRedis(t)
	r := NewRDB(client, base.DefaultKeys)
	ctx := context.Background()

	// Absent → zero time, ok=false.
	_, ok, err := r.GetLastFired(ctx, "job:1")
	if err != nil {
		t.Fatalf("get absent: %v", err)
	}
	if ok {
		t.Error("absent lastFired should report ok=false")
	}

	when := time.UnixMilli(1700000000250) // sub-second triggers survive the round trip
	if err := r.SetLastFired(ctx, "job:1", when); err != nil {
		t.Fatalf("set: %v", err)
	}
	if v, err := client.Get(ctx, base.ScheduleLastFiredKey("job:1")).Int64(); err != nil || v != when.UnixMilli() {
		t.Errorf("stored %d err=%v, want unix ms %d", v, err, when.UnixMilli())
	}
	got, ok, err := r.GetLastFired(ctx, "job:1")
	if err != nil || !ok {
		t.Fatalf("get: ok=%v err=%v", ok, err)
	}
	if !got.Equal(when) {
		t.Errorf("lastFired = %v, want %v", got, when)
	}
}

// A schedule last fired by v1.3 has only the legacy key, in unix seconds. The
// first read moves it to the new key and deletes the legacy one.
func TestLastFired_MigratesLegacyKey(t *testing.T) {
	client := testutil.NewRedis(t)
	r := NewRDB(client, base.DefaultKeys)
	ctx := context.Background()

	client.Set(ctx, base.LegacyScheduleLastFiredKey("job:1"), 1700000000, 0)
	got, ok, err := r.GetLastFired(ctx, "job:1")
	if err != nil || !ok || !got.Equal(time.Unix(1700000000, 0)) {
		t.Fatalf("get = %v ok=%v err=%v, want the legacy value", got, ok, err)
	}
	if v, err := client.Get(ctx, base.ScheduleLastFiredKey("job:1")).Int64(); err != nil || v != 1700000000000 {
		t.Errorf("new key = %d err=%v, want 1700000000000", v, err)
	}
	if n := client.Exists(ctx, base.LegacyScheduleLastFiredKey("job:1")).Val(); n != 0 {
		t.Error("legacy key not deleted")
	}

	// A value another leader already wrote under the new key wins.
	client.Set(ctx, base.LegacyScheduleLastFiredKey("job:2"), 1700000000, 0)
	client.Set(ctx, base.ScheduleLastFiredKey("job:2"), 1700000009500, 0)
	if _, _, err := r.migrateLastFired(ctx, "job:2"); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if v, _ := client.Get(ctx, base.ScheduleLastFiredKey("job:2")).Int64(); v != 1700000009500 {
		t.Errorf("new key = %d, want the value already there", v)
	}
}

// An exclusive schedule skips a trigger while the task its previous trigger
// enqueued has not reached a terminal state, counts the skip, and resumes once
// that task is completed, archived or gone.
func TestEnqueuePeriodicExclusive_SkipsWhileUnfinished(t *testing.T) {
	client := testutil.NewRedis(t)
	r := NewRDB(client, base.DefaultKeys)
	ctx := context.Background()
	const sched = "job:@every 1s#ab"

	enqueue := func(unix int64) error {
		id := fmt.Sprintf("%s:%d", sched, unix)
		msg := &base.TaskMessage{ID: id, Kind: "job", Payload: []byte("{}"), Queue: "default"}
		return r.EnqueuePeriodicExclusive(ctx, msg, id, sched, time.Minute)
	}
	setState := func(unix int64, st base.TaskState) {
		t.Helper()
		key := base.TaskKey("default", fmt.Sprintf("%s:%d", sched, unix))
		if err := client.HSet(ctx, key, "state", int(st)).Err(); err != nil {
			t.Fatalf("set state: %v", err)
		}
	}

	if err := enqueue(100); err != nil {
		t.Fatalf("first trigger: %v", err)
	}
	// Pending, active, waiting to retry: all still unfinished.
	if err := enqueue(101); !errors.Is(err, ErrPreviousUnfinished) {
		t.Fatalf("while pending: err=%v, want ErrPreviousUnfinished", err)
	}
	setState(100, base.StateActive)
	if err := enqueue(102); !errors.Is(err, ErrPreviousUnfinished) {
		t.Fatalf("while active: err=%v, want ErrPreviousUnfinished", err)
	}
	setState(100, base.StateRetry)
	if err := enqueue(103); !errors.Is(err, ErrPreviousUnfinished) {
		t.Fatalf("while retrying: err=%v, want ErrPreviousUnfinished", err)
	}

	// A skipped trigger still holds its dedup key, so a late leader cannot
	// enqueue it afterwards.
	setState(100, base.StateCompleted)
	if err := enqueue(101); !errors.Is(err, ErrDuplicateTask) {
		t.Fatalf("skipped trigger replayed: err=%v, want ErrDuplicateTask", err)
	}

	// Completed → the next trigger runs and becomes the one to watch.
	if err := enqueue(104); err != nil {
		t.Fatalf("after completed: %v", err)
	}
	if err := enqueue(105); !errors.Is(err, ErrPreviousUnfinished) {
		t.Fatalf("104 pending: err=%v, want ErrPreviousUnfinished", err)
	}
	setState(104, base.StateArchived)
	if err := enqueue(106); err != nil {
		t.Fatalf("after archived: %v", err)
	}
	// A task hash that is gone (completed without retention, discarded) is finished.
	client.Del(ctx, base.TaskKey("default", fmt.Sprintf("%s:%d", sched, 106)))
	if err := enqueue(107); err != nil {
		t.Fatalf("after hash deleted: %v", err)
	}

	if n, _ := client.XLen(ctx, base.StreamKey("default")).Result(); n != 4 {
		t.Errorf("stream len = %d, want 4 (100, 104, 106, 107)", n)
	}
	got, err := r.SkippedTriggers(ctx, []ScheduleMeta{{ID: sched, Queue: "default"}, {ID: "never", Queue: "default"}})
	if err != nil {
		t.Fatalf("skipped: %v", err)
	}
	if got[sched] != 4 || got["never"] != 0 {
		t.Errorf("skipped = %v, want %s:4 never:0", got, sched)
	}
}
