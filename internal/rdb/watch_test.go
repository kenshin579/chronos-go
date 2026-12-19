package rdb

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/kenshin579/chronos-go/internal/base"
	"github.com/kenshin579/chronos-go/internal/testutil"
)

func enqueueN(t *testing.T, r *RDB, q string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		msg := &base.TaskMessage{ID: fmt.Sprintf("%s-%d-%d", q, time.Now().UnixNano(), i), Kind: "k", Payload: []byte("{}"), Queue: q}
		if err := r.Enqueue(context.Background(), msg); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}
}

func TestLastStreamID(t *testing.T) {
	client := testutil.NewRedis(t)
	r := NewRDB(client, base.DefaultKeys)
	ctx := context.Background()
	if err := r.EnsureGroup(ctx, "default"); err != nil {
		t.Fatalf("ensure group: %v", err)
	}

	id, err := r.LastStreamID(ctx, "default")
	if err != nil {
		t.Fatalf("last id: %v", err)
	}
	if id != "0-0" {
		t.Fatalf("empty stream: last id = %q, want 0-0", id)
	}

	enqueueN(t, r, "default", 3)
	id, err = r.LastStreamID(ctx, "default")
	if err != nil {
		t.Fatalf("last id: %v", err)
	}
	entries, err := client.XRange(ctx, base.DefaultKeys.StreamKey("default"), "-", "+").Result()
	if err != nil {
		t.Fatalf("xrange: %v", err)
	}
	if want := entries[len(entries)-1].ID; id != want {
		t.Fatalf("last id = %q, want the newest entry %q", id, want)
	}
}

func TestWaitStream_ReturnsNewestEntryAfterID(t *testing.T) {
	client := testutil.NewRedis(t)
	r := NewRDB(client, base.DefaultKeys)
	ctx := context.Background()
	if err := r.EnsureGroup(ctx, "default"); err != nil {
		t.Fatalf("ensure group: %v", err)
	}
	enqueueN(t, r, "default", 2)
	after, _ := r.LastStreamID(ctx, "default")
	enqueueN(t, r, "default", 3)
	newest, _ := r.LastStreamID(ctx, "default")

	id, err := r.WaitStream(ctx, "default", after, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	if id != newest {
		t.Fatalf("wait returned %q, want the newest entry %q", id, newest)
	}
}

func TestWaitStream_ClaimsNothing(t *testing.T) {
	client := testutil.NewRedis(t)
	r := NewRDB(client, base.DefaultKeys)
	ctx := context.Background()
	if err := r.EnsureGroup(ctx, "default"); err != nil {
		t.Fatalf("ensure group: %v", err)
	}
	enqueueN(t, r, "default", 3)
	if _, err := r.WaitStream(ctx, "default", "0-0", 100*time.Millisecond); err != nil {
		t.Fatalf("wait: %v", err)
	}
	tasks, err := r.DequeueBatch(ctx, "c1", 0, "default", 10)
	if err != nil {
		t.Fatalf("dequeue: %v", err)
	}
	if len(tasks) != 3 {
		t.Fatalf("dequeued %d tasks after a watch, want all 3 still unclaimed", len(tasks))
	}
}

func TestWaitStream_TimesOutWhenNothingIsNew(t *testing.T) {
	client := testutil.NewRedis(t)
	r := NewRDB(client, base.DefaultKeys)
	ctx := context.Background()
	if err := r.EnsureGroup(ctx, "default"); err != nil {
		t.Fatalf("ensure group: %v", err)
	}
	enqueueN(t, r, "default", 1)
	after, _ := r.LastStreamID(ctx, "default")

	start := time.Now()
	_, err := r.WaitStream(ctx, "default", after, 100*time.Millisecond)
	if err != ErrNoTask {
		t.Fatalf("wait err = %v, want ErrNoTask", err)
	}
	if d := time.Since(start); d < 90*time.Millisecond {
		t.Fatalf("wait returned after %v, want it to block about 100ms", d)
	}
}

func TestWaitStream_WakesOnEnqueue(t *testing.T) {
	client := testutil.NewRedis(t)
	r := NewRDB(client, base.DefaultKeys)
	ctx := context.Background()
	if err := r.EnsureGroup(ctx, "default"); err != nil {
		t.Fatalf("ensure group: %v", err)
	}
	after, _ := r.LastStreamID(ctx, "default")

	type result struct {
		id  string
		err error
		at  time.Time
	}
	done := make(chan result, 1)
	go func() {
		id, err := r.WaitStream(ctx, "default", after, 3*time.Second)
		done <- result{id, err, time.Now()}
	}()
	time.Sleep(100 * time.Millisecond)
	sent := time.Now()
	enqueueN(t, r, "default", 1)

	res := <-done
	if res.err != nil {
		t.Fatalf("wait: %v", res.err)
	}
	if lag := res.at.Sub(sent); lag > 500*time.Millisecond {
		t.Fatalf("wait returned %v after the enqueue, want it to wake at once", lag)
	}
}
