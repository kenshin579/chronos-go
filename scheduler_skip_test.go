package chronos

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kenshin579/chronos-go/internal/base"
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
