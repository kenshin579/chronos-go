package chronos

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kenshin579/chronos-go/internal/base"
	"github.com/kenshin579/chronos-go/internal/rdb"
	"github.com/kenshin579/chronos-go/internal/testutil"
)

// recordingHandler is a slog.Handler that keeps every record so a test can
// count what the Server logged.
type recordingHandler struct {
	mu      sync.Mutex
	records []loggedRecord
}

type loggedRecord struct {
	level slog.Level
	msg   string
	queue string
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	rec := loggedRecord{level: r.Level, msg: r.Message}
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "queue" {
			rec.queue = a.Value.String()
		}
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, rec)
	h.mu.Unlock()
	return nil
}

func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingHandler) WithGroup(string) slog.Handler      { return h }

// count returns how many records match level and msg.
func (h *recordingHandler) count(level slog.Level, msg string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, r := range h.records {
		if r.level == level && r.msg == msg {
			n++
		}
	}
	return n
}

// queues returns the queue attribute of every record matching level and msg.
func (h *recordingHandler) queues(level slog.Level, msg string) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var qs []string
	for _, r := range h.records {
		if r.level == level && r.msg == msg {
			qs = append(qs, r.queue)
		}
	}
	return qs
}

const (
	groupRecreatedMsg = "chronos: consumer group was missing; recreated it"
	dequeueFailedMsg  = "chronos: dequeue failed"
)

// assertGroupRecreatedLogs checks that a Server logged at most one warning
// about the recreated group, naming the "default" queue, and no dequeue
// errors.
func assertGroupRecreatedLogs(t *testing.T, name string, h *recordingHandler) int {
	t.Helper()
	warns := h.queues(slog.LevelWarn, groupRecreatedMsg)
	if len(warns) > 1 {
		t.Errorf("%s: %d group-recreated warnings, want at most 1", name, len(warns))
	}
	for _, q := range warns {
		if q != "default" {
			t.Errorf("%s: warning names queue %q, want default", name, q)
		}
	}
	if n := h.count(slog.LevelError, dequeueFailedMsg); n != 0 {
		t.Errorf("%s: %d dequeue errors logged, want 0", name, n)
	}
	return len(warns)
}

// Regression (#67): after FLUSHDB on a running Server, the consumer group is
// gone and every XREADGROUP failed with NOGROUP until the Server restarted.
// The fetch loop now recreates the group, so a new task is processed.
func TestServer_RecreatesGroupAfterFlushDB(t *testing.T) {
	client := testutil.NewRedis(t)
	c := NewClient(client)
	defer c.Close()
	ctx := context.Background()

	var processed atomic.Int32
	mux := NewMux()
	AddHandler(mux, func(ctx context.Context, task *Task[emailArgs]) error {
		processed.Add(1)
		return nil
	})

	logs := &recordingHandler{}
	srv := NewServer(client, ServerConfig{
		Queues:      map[string]int{"default": 1},
		Concurrency: 2,
		Logger:      slog.New(logs),
	})
	if err := srv.Start(ctx, mux); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	if _, err := Enqueue(ctx, c, emailArgs{UserID: "before"}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	eventually(t, 5*time.Second, func() bool { return processed.Load() == 1 }, "first task processed")

	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flushdb: %v", err)
	}
	if _, err := Enqueue(ctx, c, emailArgs{UserID: "after"}); err != nil {
		t.Fatalf("enqueue after flush: %v", err)
	}
	eventually(t, 5*time.Second, func() bool { return processed.Load() == 2 },
		"task enqueued after FLUSHDB processed without a restart")

	// Give a repeating log a few sweeps to show up.
	time.Sleep(2 * idleSweepInterval)
	if n := assertGroupRecreatedLogs(t, "server", logs); n != 1 {
		t.Errorf("%d group-recreated warnings, want 1", n)
	}
}

// Same as above with three Servers on one queue: they may all see NOGROUP and
// recreate the group at once (BUSYGROUP is ignored), and every task is still
// processed.
func TestServer_RecreatesGroupAfterFlushDB_ThreeServers(t *testing.T) {
	client := testutil.NewRedis(t)
	c := NewClient(client)
	defer c.Close()
	ctx := context.Background()

	var processed atomic.Int32
	mux := NewMux()
	AddHandler(mux, func(ctx context.Context, task *Task[emailArgs]) error {
		processed.Add(1)
		return nil
	})

	logs := make([]*recordingHandler, 3)
	for i := range logs {
		logs[i] = &recordingHandler{}
		srv := NewServer(client, ServerConfig{
			Queues:      map[string]int{"default": 1},
			Concurrency: 2,
			Logger:      slog.New(logs[i]),
		})
		if err := srv.Start(ctx, mux); err != nil {
			t.Fatalf("start server %d: %v", i, err)
		}
		defer srv.Shutdown(context.Background())
	}

	if _, err := Enqueue(ctx, c, emailArgs{UserID: "before"}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	eventually(t, 5*time.Second, func() bool { return processed.Load() == 1 }, "first task processed")

	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flushdb: %v", err)
	}
	const after = 6
	for i := 0; i < after; i++ {
		if _, err := Enqueue(ctx, c, emailArgs{UserID: "after"}); err != nil {
			t.Fatalf("enqueue after flush: %v", err)
		}
	}
	eventually(t, 5*time.Second, func() bool { return processed.Load() == 1+after },
		"tasks enqueued after FLUSHDB processed by three Servers without a restart")

	time.Sleep(2 * idleSweepInterval)
	total := 0
	for i, h := range logs {
		total += assertGroupRecreatedLogs(t, "server "+string(rune('A'+i)), h)
	}
	if total == 0 {
		t.Error("no Server logged that it recreated the group")
	}
}

type lostGroupBlockArgs struct {
	Name string `json:"name"`
}

func (lostGroupBlockArgs) Kind() string { return "test:lostgroup:block" }

// After XGROUP DESTROY the stream is still there. The recreated group starts
// at "0", so tasks waiting in the stream are delivered. A task that was running
// is delivered again too (at-least-once), which is why Concurrency leaves room
// for the redelivered copy of the blocked task.
func TestServer_RecreatesGroupAfterGroupDestroy(t *testing.T) {
	client := testutil.NewRedis(t)
	c := NewClient(client)
	defer c.Close()
	ctx := context.Background()

	release := make(chan struct{})
	defer close(release)
	var blockedRuns atomic.Int32
	var processed atomic.Int32
	mux := NewMux()
	AddHandler(mux, func(ctx context.Context, task *Task[lostGroupBlockArgs]) error {
		blockedRuns.Add(1)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	})
	AddHandler(mux, func(ctx context.Context, task *Task[emailArgs]) error {
		processed.Add(1)
		return nil
	})

	logs := &recordingHandler{}
	srv := NewServer(client, ServerConfig{
		Queues:      map[string]int{"default": 1},
		Concurrency: 4,
		Logger:      slog.New(logs),
	})
	if err := srv.Start(ctx, mux); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	if _, err := Enqueue(ctx, c, lostGroupBlockArgs{Name: "running"}); err != nil {
		t.Fatalf("enqueue blocking task: %v", err)
	}
	eventually(t, 5*time.Second, func() bool { return blockedRuns.Load() == 1 }, "blocking task started")

	stream := base.StreamKey("default")
	if err := client.XGroupDestroy(ctx, stream, rdb.ConsumerGroup).Err(); err != nil {
		t.Fatalf("xgroup destroy: %v", err)
	}
	const waiting = 3
	for i := 0; i < waiting; i++ {
		if _, err := Enqueue(ctx, c, emailArgs{UserID: "waiting"}); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}

	eventually(t, 5*time.Second, func() bool { return processed.Load() == waiting },
		"tasks waiting in the stream processed after the group was recreated")

	time.Sleep(2 * idleSweepInterval)
	if n := assertGroupRecreatedLogs(t, "server", logs); n != 1 {
		t.Errorf("%d group-recreated warnings, want 1", n)
	}
}
