package chronos

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kenshin579/chronos-go/internal/base"
	"github.com/kenshin579/chronos-go/internal/rdb"
	"github.com/kenshin579/chronos-go/internal/testutil"
	"github.com/redis/go-redis/v9"
)

type skipArgs struct {
	N int `json:"n"`
}

func (skipArgs) Kind() string { return "sched:skip" }

// startSkipScheduler starts a fast-electing scheduler with one 1s-or-longer
// interval job and stops it when the test ends.
func startSkipScheduler(t *testing.T, client redis.UniversalClient, every time.Duration, opts ...Option) {
	t.Helper()
	s := NewScheduler(client, SchedulerConfig{LeaderTTL: 500 * time.Millisecond})
	if err := RegisterInterval(s, every, skipArgs{}, opts...); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := s.Start(t.Context()); err != nil {
		t.Fatalf("scheduler start: %v", err)
	}
	t.Cleanup(func() { s.Shutdown(context.Background()) })
}

// startSkipServer starts a server for skipArgs with the given handler.
func startSkipServer(t *testing.T, client redis.UniversalClient, retryDelay time.Duration, h func(context.Context, *Task[skipArgs]) error) {
	t.Helper()
	mux := NewMux()
	AddHandler(mux, h)
	srv := NewServer(client, ServerConfig{
		Queues:          map[string]int{"default": 1},
		Concurrency:     4,
		ForwardInterval: 50 * time.Millisecond,
		RetryDelayFunc:  func(int, error) time.Duration { return retryDelay },
	})
	if err := srv.Start(t.Context(), mux); err != nil {
		t.Fatalf("server start: %v", err)
	}
	t.Cleanup(func() { srv.Shutdown(context.Background()) })
}

// A 1s job that takes 2.5s must never run twice at once with the option on;
// the triggers that arrive while it runs are skipped and counted.
func TestScheduler_SkipIfStillRunning_NoOverlap(t *testing.T) {
	client := testutil.NewRedis(t)

	var cur, peak, runs atomic.Int32
	startSkipServer(t, client, time.Second, func(ctx context.Context, _ *Task[skipArgs]) error {
		n := cur.Add(1)
		defer cur.Add(-1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		runs.Add(1)
		select {
		case <-time.After(2500 * time.Millisecond):
		case <-ctx.Done():
		}
		return nil
	})
	startSkipScheduler(t, client, time.Second, WithSkipIfStillRunning())

	time.Sleep(6 * time.Second)

	if p := peak.Load(); p != 1 {
		t.Errorf("peak concurrent runs = %d, want 1", p)
	}
	if r := runs.Load(); r < 2 {
		t.Errorf("runs = %d, want >= 2 (the job must keep running once the previous run ends)", r)
	}
	st, err := NewInspector(client).SchedulerStatus(context.Background())
	if err != nil || len(st.Schedules) != 1 {
		t.Fatalf("status: %+v err=%v", st, err)
	}
	if got := st.Schedules[0].Skipped; got < 2 {
		t.Errorf("Skipped = %d, want >= 2", got)
	}
}

// A failing run must not hold off the next trigger by waiting out a retry
// backoff longer than the period: its retry would land after the next trigger,
// so it is dead-lettered and the next trigger runs on time.
func TestScheduler_SkipIfStillRunning_FailedRunGivesWayToNextTrigger(t *testing.T) {
	client := testutil.NewRedis(t)

	var runs atomic.Int32
	startSkipServer(t, client, 5*time.Second, func(context.Context, *Task[skipArgs]) error {
		runs.Add(1)
		return errors.New("upstream down")
	})
	startSkipScheduler(t, client, time.Second, WithSkipIfStillRunning())

	time.Sleep(4500 * time.Millisecond)

	ctx := context.Background()
	if r := runs.Load(); r < 3 {
		t.Errorf("runs = %d, want >= 3 (one per trigger, not one per backoff)", r)
	}
	if n, _ := client.ZCard(ctx, base.ArchivedKey("default")).Result(); n < 2 {
		t.Errorf("archived = %d, want >= 2", n)
	}
	if n, _ := client.ZCard(ctx, base.RetryKey("default")).Result(); n != 0 {
		t.Errorf("retry set = %d, want 0 (no retry may outlive the period)", n)
	}
}

// A retry that fits before the next trigger still happens: the option bounds
// retries by the period, it does not turn them off.
func TestScheduler_SkipIfStillRunning_RetriesWithinPeriod(t *testing.T) {
	client := testutil.NewRedis(t)

	var mu sync.Mutex
	attempts := map[string]int{}
	succeeded := make(chan string, 8)
	startSkipServer(t, client, 200*time.Millisecond, func(_ context.Context, task *Task[skipArgs]) error {
		mu.Lock()
		attempts[task.ID()]++
		n := attempts[task.ID()]
		mu.Unlock()
		if n == 1 {
			return errors.New("transient")
		}
		succeeded <- task.ID()
		return nil
	})
	startSkipScheduler(t, client, 3*time.Second, WithSkipIfStillRunning())

	select {
	case id := <-succeeded:
		mu.Lock()
		n := attempts[id]
		mu.Unlock()
		if n != 2 {
			t.Errorf("attempts for %s = %d, want 2", id, n)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("no run succeeded on its retry")
	}
	if n, _ := client.ZCard(context.Background(), base.ArchivedKey("default")).Result(); n != 0 {
		t.Errorf("archived = %d, want 0", n)
	}
}

// A run whose worker dies keeps the schedule held off while its task sits in
// the dead worker's pending list. The recoverer reclaims and re-runs it, and
// the schedule then carries on.
func TestScheduler_SkipIfStillRunning_CrashedRunIsRecovered(t *testing.T) {
	client := testutil.NewRedis(t)
	ctx := context.Background()
	startSkipScheduler(t, client, time.Second, WithSkipIfStillRunning())

	// A worker takes the first trigger's task and dies without acking it.
	r := rdb.NewRDB(client, base.DefaultKeys)
	if err := r.EnsureGroup(ctx, "default"); err != nil {
		t.Fatalf("ensure group: %v", err)
	}
	var crashed *base.TaskMessage
	waitFor(t, 5*time.Second, "the first trigger", func() bool {
		msg, _, err := r.Dequeue(ctx, "dead-worker", 100*time.Millisecond, "default")
		crashed = msg
		return err == nil
	})
	time.Sleep(2500 * time.Millisecond)
	if n, _ := client.XLen(ctx, base.StreamKey("default")).Result(); n != 1 {
		t.Fatalf("stream len = %d, want 1 (triggers must be skipped while the crashed run is pending)", n)
	}

	ran := make(chan string, 16)
	mux := NewMux()
	AddHandler(mux, func(_ context.Context, task *Task[skipArgs]) error {
		ran <- task.ID()
		return nil
	})
	srv := NewServer(client, ServerConfig{
		Queues:            map[string]int{"default": 1},
		Concurrency:       4,
		ForwardInterval:   50 * time.Millisecond,
		RecoverMinIdle:    time.Second,
		RecoverInterval:   200 * time.Millisecond,
		HeartbeatInterval: 300 * time.Millisecond,
	})
	if err := srv.Start(t.Context(), mux); err != nil {
		t.Fatalf("server start: %v", err)
	}
	t.Cleanup(func() { srv.Shutdown(context.Background()) })

	next := func() string {
		t.Helper()
		select {
		case id := <-ran:
			return id
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for a run")
			return ""
		}
	}
	if id := next(); id != crashed.ID {
		t.Fatalf("first run = %s, want the reclaimed task %s", id, crashed.ID)
	}
	if id := next(); id == crashed.ID {
		t.Fatalf("schedule did not resume: %s ran again", id)
	}
}

// The record of the last run lives in Redis, not in the leader, so a follower
// that takes over mid-run keeps skipping until that run ends.
func TestScheduler_SkipIfStillRunning_HoldsAcrossLeaderFailover(t *testing.T) {
	client := testutil.NewRedis(t)

	var cur, peak, runs atomic.Int32
	started := make(chan struct{}, 16)
	startSkipServer(t, client, time.Second, func(ctx context.Context, _ *Task[skipArgs]) error {
		n := cur.Add(1)
		defer cur.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		runs.Add(1)
		started <- struct{}{}
		select {
		case <-time.After(3 * time.Second):
		case <-ctx.Done():
		}
		return nil
	})
	mk := func() *Scheduler {
		s := NewScheduler(client, SchedulerConfig{LeaderTTL: 500 * time.Millisecond})
		if err := RegisterInterval(s, time.Second, skipArgs{}, WithSkipIfStillRunning()); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := s.Start(t.Context()); err != nil {
			t.Fatalf("scheduler start: %v", err)
		}
		t.Cleanup(func() { s.Shutdown(context.Background()) })
		return s
	}
	a, b := mk(), mk()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("no run started")
	}
	leader := a
	if b.isLeader.Load() {
		leader = b
	}
	leader.Shutdown(context.Background()) // the follower takes over mid-run

	// The run takes 3s. The new leader resumes at the first trigger after it
	// ends, and its 1s tick can pick that trigger up a second late, so wait for
	// the second run rather than a fixed window.
	waitFor(t, 8*time.Second, "the new leader to resume once the run ends", func() bool { return runs.Load() >= 2 })
	if p := peak.Load(); p != 1 {
		t.Errorf("peak concurrent runs = %d, want 1 across the handover", p)
	}
	st, err := NewInspector(client).SchedulerStatus(context.Background())
	if err != nil || len(st.Schedules) != 1 {
		t.Fatalf("status: %+v err=%v", st, err)
	}
	if got := st.Schedules[0].Skipped; got < 1 {
		t.Errorf("Skipped = %d, want >= 1", got)
	}
}

// A run stuck unfinished holds the schedule off; deleting its task, the way
// out the godoc documents, lets the next trigger run.
func TestScheduler_SkipIfStillRunning_DeleteTaskUnblocks(t *testing.T) {
	client := testutil.NewRedis(t)
	ctx := context.Background()
	// No server: the first trigger's task waits in the queue for good.
	startSkipScheduler(t, client, time.Second, WithSkipIfStillRunning())

	streamLen := func() int64 { return client.XLen(ctx, base.StreamKey("default")).Val() }
	waitFor(t, 5*time.Second, "the first trigger", func() bool { return streamLen() == 1 })
	time.Sleep(2 * time.Second)
	if n := streamLen(); n != 1 {
		t.Fatalf("stream len = %d, want 1 (the stuck run must hold the schedule off)", n)
	}

	entries, err := client.XRange(ctx, base.StreamKey("default"), "-", "+").Result()
	if err != nil || len(entries) != 1 {
		t.Fatalf("xrange: %v %v", entries, err)
	}
	stuck, _ := entries[0].Values["task_id"].(string)
	if err := NewInspector(client).DeleteTask(ctx, "default", stuck); err != nil {
		t.Fatalf("delete: %v", err)
	}
	// DeleteTask leaves the orphan stream entry, so the next trigger makes it 2.
	waitFor(t, 3*time.Second, "a trigger after the delete", func() bool { return streamLen() == 2 })
}

// The retry bound is the schedule's next trigger, in milliseconds, so it
// follows cron specs too; a schedule without the option sets no bound.
func TestEnqueueTrigger_RetryUntilIsNextTrigger(t *testing.T) {
	client := testutil.NewRedis(t)
	ctx := context.Background()
	s := NewScheduler(client, SchedulerConfig{Location: time.UTC})
	if err := RegisterCron(s, "*/5 * * * *", skipArgs{N: 1}, WithSkipIfStillRunning()); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := RegisterCron(s, "*/5 * * * *", skipArgs{N: 2}); err != nil {
		t.Fatalf("register: %v", err)
	}

	trigger := time.Date(2026, 12, 6, 10, 5, 0, 0, time.UTC)
	for i, want := range []int64{trigger.Add(5 * time.Minute).UnixMilli(), 0} {
		e := s.entries[i]
		if err := s.enqueueTrigger(ctx, e, trigger); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
		raw, err := client.HGet(ctx, base.TaskKey("default", fmt.Sprintf("%s:%d", e.id, trigger.UnixMilli())), "msg").Result()
		if err != nil {
			t.Fatalf("task %d: %v", i, err)
		}
		msg, err := base.DecodeMessage([]byte(raw))
		if err != nil {
			t.Fatalf("decode %d: %v", i, err)
		}
		if msg.RetryUntilMs != want || msg.LegacyRetryUntil != 0 {
			t.Errorf("entry %d: RetryUntilMs = %d (legacy %d), want %d", i, msg.RetryUntilMs, msg.LegacyRetryUntil, want)
		}
	}
}

// The server retries a failure only when the retry can start before the
// deadline, counting the forwarder's interval (50ms here), and dead-letters it
// otherwise. A task enqueued before the upgrade carries the deadline in unix
// seconds and is held to it too. A task without one retries as before.
func TestServer_RetryUntilBoundsRetry(t *testing.T) {
	client := testutil.NewRedis(t)
	ctx := context.Background()
	r := rdb.NewRDB(client, base.DefaultKeys)
	now := time.Now()
	for id, until := range map[string]struct{ ms, legacy int64 }{
		"fits":            {ms: now.Add(time.Hour).UnixMilli()},
		"too-late":        {ms: now.Add(2 * time.Second).UnixMilli()},                     // a 5s retry starts after it
		"forwarder-late":  {ms: now.Add(5*time.Second + 25*time.Millisecond).UnixMilli()}, // only the forwarder's pass is late
		"legacy-fits":     {legacy: now.Add(time.Hour).Unix()},
		"legacy-too-late": {legacy: now.Add(2 * time.Second).Unix()},
		"unbounded":       {},
	} {
		msg := &base.TaskMessage{ID: id, Kind: skipArgs{}.Kind(), Payload: []byte("{}"), Queue: "default", MaxRetry: 5,
			RetryUntilMs: until.ms, LegacyRetryUntil: until.legacy}
		if err := r.Enqueue(ctx, msg); err != nil {
			t.Fatalf("enqueue %s: %v", id, err)
		}
	}
	startSkipServer(t, client, 5*time.Second, func(context.Context, *Task[skipArgs]) error {
		return errors.New("fail")
	})

	retryKey, archivedKey := base.RetryKey("default"), base.ArchivedKey("default")
	waitFor(t, 5*time.Second, "every task to fail once", func() bool {
		return client.ZCard(ctx, retryKey).Val()+client.ZCard(ctx, archivedKey).Val() == 6
	})
	if got := slices.Sorted(slices.Values(client.ZRange(ctx, retryKey, 0, -1).Val())); !slices.Equal(got, []string{"fits", "legacy-fits", "unbounded"}) {
		t.Errorf("retrying = %v, want [fits legacy-fits unbounded]", got)
	}
	if got := slices.Sorted(slices.Values(client.ZRange(ctx, archivedKey, 0, -1).Val())); !slices.Equal(got, []string{"forwarder-late", "legacy-too-late", "too-late"}) {
		t.Errorf("dead-lettered = %v, want [forwarder-late legacy-too-late too-late]", got)
	}
}
