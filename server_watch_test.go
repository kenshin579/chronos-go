package chronos

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/kenshin579/chronos-go/internal/base"
	"github.com/kenshin579/chronos-go/internal/rdb"
	"github.com/kenshin579/chronos-go/internal/testutil"
)

// watchPingArgs carries its enqueue time so the handler can measure pickup lag.
type watchPingArgs struct {
	Sent int64 `json:"sent"` // unix ns
}

func (watchPingArgs) Kind() string { return "test:watch-ping" }

type watchTickArgs struct{}

func (watchTickArgs) Kind() string { return "test:watch-tick" }

type watchBusyArgs struct{}

func (watchBusyArgs) Kind() string { return "test:watch-busy" }

// An idle Server must pick up a task on any of its queues at once, not only on
// the one it happens to be blocked on. Before queue watchers it blocked on one
// queue for up to a second, so a task in another queue waited up to 1s.
func TestServer_PicksUpPromptlyOnEveryQueue(t *testing.T) {
	for _, strict := range []bool{false, true} {
		t.Run("strict="+strconv.FormatBool(strict), func(t *testing.T) {
			client := testutil.NewRedis(t)
			c := NewClient(client)
			defer c.Close()

			lags := make(chan time.Duration, 64)
			mux := NewMux()
			AddHandler(mux, func(_ context.Context, task *Task[watchPingArgs]) error {
				lags <- time.Since(time.Unix(0, task.Args.Sent))
				return nil
			})
			queues := map[string]int{"critical": 3, "default": 2, "low": 1}
			srv := NewServer(client, ServerConfig{Queues: queues, Concurrency: 4, StrictPriority: strict})
			if err := srv.Start(t.Context(), mux); err != nil {
				t.Fatalf("start: %v", err)
			}
			t.Cleanup(func() { srv.Shutdown(context.Background()) })

			for round := 0; round < 3; round++ {
				for _, q := range []string{"low", "default", "critical"} {
					time.Sleep(150 * time.Millisecond) // let the Server go idle
					if _, err := Enqueue(t.Context(), c, watchPingArgs{Sent: time.Now().UnixNano()}, WithQueue(q)); err != nil {
						t.Fatalf("enqueue %s: %v", q, err)
					}
					select {
					case lag := <-lags:
						if lag > 300*time.Millisecond {
							t.Errorf("round %d: task in %q picked up after %v, want well under a second", round, q, lag)
						}
					case <-time.After(3 * time.Second):
						t.Fatalf("round %d: task in %q was not picked up", round, q)
					}
				}
			}
		})
	}
}

// The README advises a sub-second schedule to use its own queue with
// WithSkipIfStillRunning. On a Server with more than one queue, each trigger
// used to sit pending for up to a second, so most later triggers were skipped
// (11 of 100 ran in a measurement). Now every trigger runs.
func TestServer_SkipIfStillRunningScheduleRunsOnMultiQueueServer(t *testing.T) {
	client := testutil.NewRedis(t)
	var runs atomic.Int32
	mux := NewMux()
	AddHandler(mux, func(_ context.Context, _ *Task[watchTickArgs]) error {
		runs.Add(1)
		time.Sleep(5 * time.Millisecond)
		return nil
	})
	srv := NewServer(client, ServerConfig{Queues: map[string]int{"default": 1, "poll": 1}, Concurrency: 4})
	if err := srv.Start(t.Context(), mux); err != nil {
		t.Fatalf("server start: %v", err)
	}
	t.Cleanup(func() { srv.Shutdown(context.Background()) })

	s := NewScheduler(client, SchedulerConfig{})
	if err := RegisterInterval(s, 100*time.Millisecond, watchTickArgs{}, WithQueue("poll"), WithSkipIfStillRunning()); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := s.Start(t.Context()); err != nil {
		t.Fatalf("scheduler start: %v", err)
	}
	time.Sleep(3 * time.Second)
	s.Shutdown(context.Background())

	// About 30 triggers in 3s; allow slack for the leader's start-up and a
	// slow CI host, but far above the ~3 the old fetch loop managed.
	if n := runs.Load(); n < 20 {
		t.Fatalf("ran %d times in 3s, want about 30 (one per 100ms trigger)", n)
	}
}

// The watchers run only while the fetch loop is idle. A Server that always has
// work must not spend a Redis command per enqueued task on them.
func TestServer_WatchersStayQuietWhileBusy(t *testing.T) {
	client := testutil.NewRedis(t)
	c := NewClient(client)
	defer c.Close()

	const prefill, produced = 300, 1500
	for i := 0; i < prefill; i++ {
		if _, err := Enqueue(t.Context(), c, watchBusyArgs{}); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}

	var done atomic.Int32
	mux := NewMux()
	AddHandler(mux, func(_ context.Context, _ *Task[watchBusyArgs]) error {
		time.Sleep(2 * time.Millisecond)
		done.Add(1)
		return nil
	})
	before := xreadCalls(t, client)
	srv := NewServer(client, ServerConfig{Queues: map[string]int{"default": 1, "other": 1}, Concurrency: 2})
	if err := srv.Start(t.Context(), mux); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { srv.Shutdown(context.Background()) })

	// Enqueue faster than two 2ms workers drain, so the Server never runs dry.
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := 0; i < produced; i++ {
			if _, err := Enqueue(context.Background(), c, watchBusyArgs{}); err != nil {
				t.Errorf("enqueue: %v", err)
				return
			}
		}
	})
	wg.Wait()
	waitFor(t, 30*time.Second, "every task done", func() bool { return done.Load() == prefill+produced })

	// Unparked, the default queue's watcher would read about once per
	// enqueue (~1,500). Parked, only the idle stretches count: a few reads at
	// each switch to idle plus one per watcher per second.
	if n := xreadCalls(t, client) - before; n > 60 {
		t.Fatalf("watchers sent %d XREADs while the Server was busy with %d tasks, want only a few", n, prefill+produced)
	}
}

type watchNoiseArgs struct{}

func (watchNoiseArgs) Kind() string { return "test:watch-noise" }

// A resumed queue's backlog arrived while it was paused, so its watcher has
// already read past it and only a full sweep reads it. Wake-ups that find
// nothing (here: enqueues into a queue that is still paused) must not keep
// postponing that sweep.
func TestServer_ResumedBacklogIsPickedUpWhileOtherWakeUpsFindNothing(t *testing.T) {
	client := testutil.NewRedis(t)
	c := NewClient(client)
	defer c.Close()
	ctx := t.Context()
	r := rdb.NewRDB(client, base.DefaultKeys)

	var done atomic.Int32
	mux := NewMux()
	AddHandler(mux, func(_ context.Context, _ *Task[watchBusyArgs]) error { done.Add(1); return nil })
	AddHandler(mux, func(_ context.Context, _ *Task[watchNoiseArgs]) error { return nil })

	for _, q := range []string{"x", "y"} {
		if err := r.PauseQueue(ctx, q); err != nil {
			t.Fatalf("pause %s: %v", q, err)
		}
	}
	srv := NewServer(client, ServerConfig{Queues: map[string]int{"x": 1, "y": 1}, Concurrency: 2})
	if err := srv.Start(ctx, mux); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { srv.Shutdown(context.Background()) })
	time.Sleep(pauseCheckInterval + 500*time.Millisecond) // the Server has seen both pauses

	for i := 0; i < 3; i++ {
		if _, err := Enqueue(ctx, c, watchBusyArgs{}, WithQueue("x")); err != nil {
			t.Fatalf("enqueue x: %v", err)
		}
	}
	// y stays paused and gets an enqueue every 300ms: each one wakes the
	// Server, and each wake-up finds nothing to claim.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		tick := time.NewTicker(300 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				if _, err := Enqueue(context.Background(), c, watchNoiseArgs{}, WithQueue("y")); err != nil {
					t.Errorf("enqueue y: %v", err)
					return
				}
			}
		}
	})
	defer func() { close(stop); wg.Wait() }()

	time.Sleep(500 * time.Millisecond)
	if err := r.ResumeQueue(ctx, "x"); err != nil {
		t.Fatalf("resume: %v", err)
	}
	waitFor(t, pauseCheckInterval+idleSweepInterval+time.Second, "x's backlog", func() bool { return done.Load() == 3 })
}

// The Queues map is shared with the caller. A queue added between NewServer
// and Start must get a working watcher.
func TestServer_QueueAddedAfterNewServerIsWatched(t *testing.T) {
	client := testutil.NewRedis(t)
	c := NewClient(client)
	defer c.Close()

	lags := make(chan time.Duration, 4)
	mux := NewMux()
	AddHandler(mux, func(_ context.Context, task *Task[watchPingArgs]) error {
		lags <- time.Since(time.Unix(0, task.Args.Sent))
		return nil
	})
	queues := map[string]int{"default": 1}
	srv := NewServer(client, ServerConfig{Queues: queues, Concurrency: 2})
	queues["late"] = 1
	if err := srv.Start(t.Context(), mux); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { srv.Shutdown(context.Background()) })

	time.Sleep(150 * time.Millisecond) // let the Server go idle
	if _, err := Enqueue(t.Context(), c, watchPingArgs{Sent: time.Now().UnixNano()}, WithQueue("late")); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	select {
	case lag := <-lags:
		if lag > 300*time.Millisecond {
			t.Fatalf("task in the late queue picked up after %v, want at once", lag)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("task in the late queue was not picked up")
	}
}

// The watchers hold a connection each while the Server is idle. On the
// caller's pool, 24 queues against PoolSize 4 stalled the caller's own
// commands (an Enqueue took 14.7s). They use a pool of their own instead.
func TestServer_WatchersDoNotStarveTheCallersPool(t *testing.T) {
	seed := testutil.NewRedis(t) // skips without Redis; flushes the test DB
	small := redis.NewClient(&redis.Options{Addr: seed.(*redis.Client).Options().Addr, DB: testutil.TestDB, PoolSize: 4})
	defer small.Close()
	c := NewClient(small)
	defer c.Close()

	lags := make(chan time.Duration, 4)
	mux := NewMux()
	AddHandler(mux, func(_ context.Context, task *Task[watchPingArgs]) error {
		lags <- time.Since(time.Unix(0, task.Args.Sent))
		return nil
	})
	queues := map[string]int{}
	for i := range 24 {
		queues["q"+strconv.Itoa(i)] = 1
	}
	srv := NewServer(small, ServerConfig{Queues: queues, Concurrency: 2})
	if err := srv.Start(t.Context(), mux); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { srv.Shutdown(context.Background()) })
	time.Sleep(300 * time.Millisecond) // idle: every watcher is in a blocking read

	start := time.Now()
	if _, err := Enqueue(t.Context(), c, watchPingArgs{Sent: time.Now().UnixNano()}, WithQueue("q7")); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Errorf("Enqueue on the Server's client took %v while the Server was idle, want a normal round trip", d)
	}
	select {
	case lag := <-lags:
		if lag > 500*time.Millisecond {
			t.Errorf("task picked up after %v, want at once", lag)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("task was not picked up")
	}
}

// The watchers' pool is the Server's own: one connection per queue while
// idle, named for CLIENT LIST, and closed by Shutdown.
func TestServer_WatchersUseTheirOwnConnections(t *testing.T) {
	client := testutil.NewRedis(t)
	watchConns := func() int {
		list, err := client.ClientList(context.Background()).Result()
		if err != nil {
			t.Fatalf("client list: %v", err)
		}
		return strings.Count(list, " name="+watchClientSuffix+" ")
	}

	srv := NewServer(client, ServerConfig{Queues: map[string]int{"a": 1, "b": 1, "c": 1}, Concurrency: 2})
	if err := srv.Start(t.Context(), NewMux()); err != nil {
		t.Fatalf("start: %v", err)
	}
	waitFor(t, 3*time.Second, "one watcher connection per queue", func() bool { return watchConns() == 3 })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	waitFor(t, 3*time.Second, "watcher connections closed", func() bool { return watchConns() == 0 })
}

// xreadCalls returns how many XREAD commands the Redis server has run.
func xreadCalls(t *testing.T, client redis.UniversalClient) int64 {
	t.Helper()
	info, err := client.Info(context.Background(), "commandstats").Result()
	if err != nil {
		t.Fatalf("info commandstats: %v", err)
	}
	for _, line := range strings.Split(info, "\n") {
		rest, ok := strings.CutPrefix(strings.TrimSpace(line), "cmdstat_xread:calls=")
		if !ok {
			continue
		}
		calls, _, _ := strings.Cut(rest, ",")
		n, err := strconv.ParseInt(calls, 10, 64)
		if err != nil {
			t.Fatalf("parse %q: %v", line, err)
		}
		return n
	}
	return 0 // never called yet
}
