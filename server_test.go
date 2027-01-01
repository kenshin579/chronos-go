package chronos

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/kenshin579/chronos-go/internal/base"
	"github.com/kenshin579/chronos-go/internal/rdb"
	"github.com/kenshin579/chronos-go/internal/testutil"
)

func TestServer_ProcessesEnqueuedTask(t *testing.T) {
	client := testutil.NewRedis(t)
	c := NewClient(client)
	defer c.Close()

	var (
		mu      sync.Mutex
		gotUser string
		done    = make(chan struct{})
	)
	mux := NewMux()
	AddHandler(mux, func(ctx context.Context, task *Task[emailArgs]) error {
		mu.Lock()
		gotUser = task.Args.UserID
		mu.Unlock()
		close(done)
		return nil
	})

	srv := NewServer(client, ServerConfig{
		Queues:      map[string]int{"default": 1},
		Concurrency: 4,
	})
	ctx := context.Background()
	if err := srv.Start(ctx, mux); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	if _, err := Enqueue(ctx, c, emailArgs{UserID: "u99"}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not invoked within 5s")
	}

	mu.Lock()
	defer mu.Unlock()
	if gotUser != "u99" {
		t.Errorf("handler received user %q, want u99", gotUser)
	}
}

// Regression: a task enqueued BEFORE the first server ever starts (so before
// the consumer group exists) must still be delivered. With the group created
// at "$" instead of "0", such tasks were invisible to XREADGROUP forever.
func TestServer_ProcessesTaskEnqueuedBeforeStart(t *testing.T) {
	client := testutil.NewRedis(t)
	c := NewClient(client)
	defer c.Close()
	ctx := context.Background()

	// Enqueue first — no server has run, so the stream exists but no group.
	if _, err := Enqueue(ctx, c, emailArgs{UserID: "early"}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	done := make(chan struct{})
	mux := NewMux()
	AddHandler(mux, func(ctx context.Context, task *Task[emailArgs]) error {
		close(done)
		return nil
	})
	srv := NewServer(client, ServerConfig{Queues: map[string]int{"default": 1}, Concurrency: 1})
	if err := srv.Start(ctx, mux); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("task enqueued before server start was never processed")
	}
}

func TestServer_ShutdownIsClean(t *testing.T) {
	client := testutil.NewRedis(t)
	srv := NewServer(client, ServerConfig{Queues: map[string]int{"default": 1}, Concurrency: 2})
	if err := srv.Start(context.Background(), NewMux()); err != nil {
		t.Fatalf("start: %v", err)
	}
	// Shutdown should return promptly without deadlock.
	shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	// A second call finds nothing left to wait for.
	if err := srv.Shutdown(shutCtx); err != nil {
		t.Fatalf("second shutdown: %v", err)
	}
}

// drainConfig makes a lease lapse quickly, so a test can hold a handler for
// longer than RecoverMinIdle and see whether another Server reclaims its task.
func drainConfig() ServerConfig {
	return ServerConfig{
		Queues:            map[string]int{"default": 1},
		Concurrency:       2,
		ForwardInterval:   50 * time.Millisecond,
		RecoverInterval:   100 * time.Millisecond,
		RecoverMinIdle:    600 * time.Millisecond,
		HeartbeatInterval: 100 * time.Millisecond,
	}
}

// startDraining starts Server A, hands it one task (enqueued with opts) whose
// handler ignores its cancellation and runs until release is called, and then
// starts Server B on the same queue. bRuns counts the times B ran the task.
func startDraining(t *testing.T, client redis.UniversalClient, startCtx context.Context, opts ...Option) (a *Server, aCancelled <-chan struct{}, release func(), bRuns *atomic.Int32) {
	t.Helper()
	ctx := context.Background()
	c := NewClient(client)

	started := make(chan struct{})
	cancelled := make(chan struct{})
	released := make(chan struct{})
	release = sync.OnceFunc(func() { close(released) })

	muxA := NewMux()
	AddHandler(muxA, func(ctx context.Context, task *Task[emailArgs]) error {
		close(started)
		<-ctx.Done()
		close(cancelled)
		<-released
		return nil
	})
	a = NewServer(client, drainConfig())
	if err := a.Start(startCtx, muxA); err != nil {
		t.Fatalf("start A: %v", err)
	}
	t.Cleanup(func() {
		release()
		_ = a.Shutdown(context.Background())
	})
	if _, err := Enqueue(ctx, c, emailArgs{UserID: "u1"}, opts...); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not invoked within 5s")
	}

	bRuns = new(atomic.Int32)
	muxB := NewMux()
	AddHandler(muxB, func(ctx context.Context, task *Task[emailArgs]) error {
		bRuns.Add(1)
		return nil
	})
	b := NewServer(client, drainConfig())
	if err := b.Start(ctx, muxB); err != nil {
		t.Fatalf("start B: %v", err)
	}
	t.Cleanup(func() { _ = b.Shutdown(context.Background()) })
	return a, cancelled, release, bRuns
}

// A handler that is still draining after Shutdown starts keeps its lease and
// its unique lock, so another Server does not run the task a second time.
func TestServer_ShutdownKeepsHeartbeatWhileDraining(t *testing.T) {
	client := testutil.NewRedis(t)
	ctx := context.Background()
	opts := []Option{WithMaxRetry(3), WithUnique(time.Second)}
	a, cancelled, release, bRuns := startDraining(t, client, ctx, opts...)

	shutdownErr := make(chan error, 1)
	go func() { shutdownErr <- a.Shutdown(ctx) }()
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not cancelled when Shutdown started")
	}

	// Drain for 3x RecoverMinIdle, which also outlives the unique lock's TTL.
	time.Sleep(1800 * time.Millisecond)
	if _, err := Enqueue(ctx, NewClient(client), emailArgs{UserID: "u1"}, opts...); !errors.Is(err, ErrDuplicateTask) {
		t.Errorf("enqueue while draining: err = %v, want ErrDuplicateTask (unique lock must be renewed)", err)
	}
	release()
	select {
	case err := <-shutdownErr:
		if err != nil {
			t.Fatalf("shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return after the handler finished")
	}

	// Leave B time to (wrongly) recover the task if anything is left of it.
	time.Sleep(time.Second)
	if n := bRuns.Load(); n != 0 {
		t.Errorf("the other Server ran the draining task %d times, want 0", n)
	}
}

// Once the Shutdown context expires, the heartbeat stops and another Server
// recovers the task that is still unfinished.
func TestServer_ShutdownTimeoutHandsTaskOver(t *testing.T) {
	client := testutil.NewRedis(t)
	a, _, release, bRuns := startDraining(t, client, context.Background(), WithMaxRetry(3))

	shutCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	if err := a.Shutdown(shutCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown: err = %v, want DeadlineExceeded", err)
	}
	if n := bRuns.Load(); n != 0 {
		t.Errorf("the other Server ran the task %d times before the Shutdown context expired, want 0", n)
	}
	// The handler on A is still running; only its lease has been given up.
	eventually(t, 10*time.Second, func() bool { return bRuns.Load() == 1 },
		"the other Server should recover the unfinished task")

	release()
	shutCtx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	if err := a.Shutdown(shutCtx2); err != nil {
		t.Errorf("second shutdown: %v", err)
	}
}

// Cancelling only the Start context drains the same way, and every goroutine of
// the Server ends once the last handler returns, without a Shutdown call.
func TestServer_StartContextCancelDrainsAndStops(t *testing.T) {
	client := testutil.NewRedis(t)
	startCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, cancelled, release, bRuns := startDraining(t, client, startCtx, WithMaxRetry(3))

	cancel()
	<-cancelled
	time.Sleep(1800 * time.Millisecond) // 3x RecoverMinIdle
	if n := bRuns.Load(); n != 0 {
		t.Errorf("the other Server ran the draining task %d times, want 0", n)
	}
	release()

	stopped := make(chan struct{})
	go func() { a.wg.Wait(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("goroutines still running after the Start context was cancelled")
	}
}

// eventually는 cond가 참이 될 때까지 최대 timeout 동안 폴링한다.
func eventually(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v: %s", timeout, msg)
}

func TestServer_ErrorHandlerMovesToRetry(t *testing.T) {
	client := testutil.NewRedis(t)
	c := NewClient(client)
	defer c.Close()

	handled := make(chan struct{}, 1)
	mux := NewMux()
	AddHandler(mux, func(ctx context.Context, task *Task[emailArgs]) error {
		select {
		case handled <- struct{}{}:
		default:
		}
		return errors.New("boom")
	})

	srv := NewServer(client, ServerConfig{
		Queues:         map[string]int{"default": 1},
		Concurrency:    2,
		RetryDelayFunc: func(retried int, err error) time.Duration { return time.Hour },
	})
	ctx := context.Background()
	if err := srv.Start(ctx, mux); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	info, err := Enqueue(ctx, c, emailArgs{UserID: "u1"}, WithMaxRetry(3))
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	select {
	case <-handled:
	case <-time.After(5 * time.Second):
		t.Fatal("handler not invoked")
	}

	eventually(t, 5*time.Second, func() bool {
		p, _ := client.XPending(ctx, base.StreamKey("default"), rdb.ConsumerGroup).Result()
		inRetry := client.ZScore(ctx, base.RetryKey("default"), info.ID).Err() == nil
		return p != nil && p.Count == 0 && inRetry
	}, "error task should be acked out of the PEL and moved to the retry ZSET")
}

func TestServer_UnregisteredKindMovesToRetry(t *testing.T) {
	client := testutil.NewRedis(t)
	c := NewClient(client)
	defer c.Close()

	srv := NewServer(client, ServerConfig{
		Queues:         map[string]int{"default": 1},
		Concurrency:    2,
		RetryDelayFunc: func(retried int, err error) time.Duration { return time.Hour },
	})
	ctx := context.Background()
	if err := srv.Start(ctx, NewMux()); err != nil { // no handlers
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	info, err := Enqueue(ctx, c, emailArgs{UserID: "u1"}, WithMaxRetry(3))
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	eventually(t, 5*time.Second, func() bool {
		return client.ZScore(ctx, base.RetryKey("default"), info.ID).Err() == nil
	}, "unregistered-kind task should be retried (a handler may be registered later)")
}
