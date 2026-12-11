package chronos

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kenshin579/chronos-go/internal/base"
	"github.com/kenshin579/chronos-go/internal/testutil"
	"github.com/redis/go-redis/v9"
	cron "github.com/robfig/cron/v3"
)

type tickArgs struct {
	N int `json:"n"`
}

func (tickArgs) Kind() string { return "sched:tick" }

// An @every spec gets RegisterInterval's schedule, zone prefix or not: cron's
// own @every would round 250ms up to a second.
func TestRegisterCron_EveryUsesIntervalSchedule(t *testing.T) {
	s := newOfflineScheduler(time.UTC)
	for _, spec := range []string{"@every 250ms", "CRON_TZ=Asia/Seoul @every 250ms"} {
		if err := RegisterCron(s, spec, tickArgs{}); err != nil {
			t.Fatalf("%q: %v", spec, err)
		}
		if got, ok := s.entries[len(s.entries)-1].schedule.(every); !ok || got.period != 250*time.Millisecond {
			t.Errorf("%q: schedule = %#v, want every{250ms}", spec, s.entries[len(s.entries)-1].schedule)
		}
	}
}

func TestRegisterCron_RejectsBadSpec(t *testing.T) {
	client := testutil.NewRedis(t)
	s := NewScheduler(client, SchedulerConfig{})
	if err := RegisterCron(s, "not a cron", tickArgs{}); err == nil {
		t.Error("bad cron spec must be rejected")
	}
}

// Two schedulers on the same Redis, both registering the same 1s interval job,
// must together enqueue each trigger only once (leader-only + deterministic dedup).
func TestScheduler_SingleExecutionAcrossInstances(t *testing.T) {
	client := testutil.NewRedis(t)
	ctx := context.Background()

	// A consuming client + server counts how many tasks actually run.
	c := NewClient(client)
	defer c.Close()
	var runs atomic.Int32
	mux := NewMux()
	AddHandler(mux, func(ctx context.Context, task *Task[tickArgs]) error {
		runs.Add(1)
		return nil
	})
	srv := NewServer(client, ServerConfig{Queues: map[string]int{"default": 1}, Concurrency: 4})
	if err := srv.Start(ctx, mux); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	newSched := func() *Scheduler {
		s := NewScheduler(client, SchedulerConfig{LeaderTTL: 500 * time.Millisecond})
		if err := RegisterInterval(s, 1*time.Second, tickArgs{N: 1}); err != nil {
			t.Fatalf("register: %v", err)
		}
		return s
	}
	s1, s2 := newSched(), newSched()
	if err := s1.Start(ctx); err != nil {
		t.Fatalf("s1 start: %v", err)
	}
	if err := s2.Start(ctx); err != nil {
		t.Fatalf("s2 start: %v", err)
	}
	var once sync.Once
	stop := func() { once.Do(func() { s1.Shutdown(context.Background()); s2.Shutdown(context.Background()) }) }
	defer stop()

	// Over ~3.5s a 1s job should fire ~3 times — and crucially the same number
	// whether one or two schedulers are running (no duplication).
	time.Sleep(3500 * time.Millisecond)
	stop()
	time.Sleep(300 * time.Millisecond) // let in-flight finish

	got := runs.Load()
	if got < 2 || got > 5 {
		t.Errorf("runs = %d, want ~3 (2 schedulers must not double-enqueue)", got)
	}
}

type reportArgs struct {
	Team string `json:"team"`
}

func (reportArgs) Kind() string { return "sched:report" }

// Two jobs with the same kind and spec but different payloads must get distinct
// schedule IDs; otherwise their dedup/task/lastFired keys collide and one would
// be silently dropped.
func TestRegister_DistinctIDsForDifferentPayloads(t *testing.T) {
	client := testutil.NewRedis(t)
	s := NewScheduler(client, SchedulerConfig{})
	if err := RegisterInterval(s, time.Minute, reportArgs{Team: "A"}); err != nil {
		t.Fatalf("register A: %v", err)
	}
	if err := RegisterInterval(s, time.Minute, reportArgs{Team: "B"}); err != nil {
		t.Fatalf("register B: %v", err)
	}
	if len(s.entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(s.entries))
	}
	if s.entries[0].id == s.entries[1].id {
		t.Errorf("same-kind+spec jobs with different payloads share id %q (would collide)", s.entries[0].id)
	}
}

func newOfflineScheduler(loc *time.Location) *Scheduler {
	// NewScheduler never dials; RegisterCron does no Redis I/O. A bare client keeps
	// these schedule-parsing tests hermetic (no live Redis, no t.Skip).
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	return NewScheduler(client, SchedulerConfig{Location: loc})
}

func TestRegisterCron_HonorsSchedulerLocation(t *testing.T) {
	seoul, err := time.LoadLocation("Asia/Seoul")
	if err != nil {
		t.Fatalf("load Asia/Seoul: %v", err)
	}
	s := newOfflineScheduler(seoul)
	if err := RegisterCron(s, "0 5 * * *", tickArgs{}); err != nil {
		t.Fatalf("RegisterCron: %v", err)
	}
	ss, ok := s.entries[0].schedule.(*cron.SpecSchedule)
	if !ok {
		t.Fatalf("schedule type = %T, want *cron.SpecSchedule", s.entries[0].schedule)
	}
	if ss.Location != seoul {
		t.Errorf("schedule Location = %v, want Asia/Seoul", ss.Location)
	}
	// Behavior: 0 5 * * * must fire at 05:00 KST (= 20:00 UTC), not 05:00 UTC.
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	next := s.entries[0].schedule.Next(base)
	if h := next.In(seoul).Hour(); h != 5 {
		t.Errorf("next fire hour in KST = %d, want 5", h)
	}
	if h := next.UTC().Hour(); h != 20 {
		t.Errorf("next fire hour in UTC = %d, want 20 (05:00 KST)", h)
	}
}

func TestRegisterCron_PreservesExplicitCronTZ(t *testing.T) {
	seoul, _ := time.LoadLocation("Asia/Seoul")
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("load America/New_York: %v", err)
	}
	s := newOfflineScheduler(seoul)
	if err := RegisterCron(s, "CRON_TZ=America/New_York 0 5 * * *", tickArgs{}); err != nil {
		t.Fatalf("RegisterCron: %v", err)
	}
	ss := s.entries[0].schedule.(*cron.SpecSchedule)
	if ss.Location.String() != ny.String() {
		t.Errorf("explicit CRON_TZ overridden: Location = %v, want America/New_York", ss.Location)
	}
}

func TestRegisterCron_DefaultLocationUnchanged(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	s := NewScheduler(client, SchedulerConfig{})
	if err := RegisterCron(s, "0 5 * * *", tickArgs{}); err != nil {
		t.Fatalf("RegisterCron: %v", err)
	}
	ss := s.entries[0].schedule.(*cron.SpecSchedule)
	if ss.Location != time.Local {
		t.Errorf("default Location = %v, want time.Local", ss.Location)
	}
}

// triggerOf returns the trigger time a schedule's task ID carries.
func triggerOf(t *testing.T, id string) time.Time {
	t.Helper()
	ms, err := strconv.ParseInt(id[strings.LastIndex(id, ":")+1:], 10, 64)
	if err != nil {
		t.Fatalf("trigger ID %q: %v", id, err)
	}
	return time.UnixMilli(ms)
}

// The leader wakes at each trigger, so a 250ms schedule runs every trigger,
// each within a few ms of its time rather than at the next whole-second check.
func TestScheduler_SubSecondFiresEveryTriggerOnTime(t *testing.T) {
	client := testutil.NewRedis(t)
	var mu sync.Mutex
	var triggers []time.Time
	var lags []time.Duration
	mux := NewMux()
	AddHandler(mux, func(_ context.Context, task *Task[tickArgs]) error {
		trigger := triggerOf(t, task.ID())
		mu.Lock()
		triggers = append(triggers, trigger)
		lags = append(lags, time.Since(trigger))
		mu.Unlock()
		return nil
	})
	srv := NewServer(client, ServerConfig{Queues: map[string]int{"default": 1}, Concurrency: 4})
	if err := srv.Start(t.Context(), mux); err != nil {
		t.Fatalf("server start: %v", err)
	}
	t.Cleanup(func() { srv.Shutdown(context.Background()) })

	s := NewScheduler(client, SchedulerConfig{})
	if err := RegisterInterval(s, 250*time.Millisecond, tickArgs{}); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := s.Start(t.Context()); err != nil {
		t.Fatalf("scheduler start: %v", err)
	}
	t.Cleanup(func() { s.Shutdown(context.Background()) })

	waitFor(t, 5*time.Second, "eight runs", func() bool { mu.Lock(); defer mu.Unlock(); return len(triggers) >= 8 })
	mu.Lock()
	defer mu.Unlock()
	slices.SortFunc(triggers, time.Time.Compare)
	for i, tr := range triggers {
		if tr.UnixMilli()%250 != 0 {
			t.Errorf("trigger %v is off the 250ms grid", tr.UnixMilli())
		}
		if i > 0 && tr.Sub(triggers[i-1]) != 250*time.Millisecond {
			t.Errorf("triggers %v then %v: want one every 250ms, none missed", triggers[i-1].UnixMilli(), tr.UnixMilli())
		}
	}
	for _, lag := range lags {
		if lag < 0 || lag >= 90*time.Millisecond {
			t.Errorf("run started %v after its trigger, want within a few ms", lag)
		}
	}
}

// Two schedulers share a 100ms schedule and the leader leaves halfway: each
// trigger still runs at most once, and the follower picks up the schedule.
func TestScheduler_SubSecondHandoverNoDuplicates(t *testing.T) {
	client := testutil.NewRedis(t)
	var mu sync.Mutex
	seen := map[int64]int{}
	mux := NewMux()
	AddHandler(mux, func(_ context.Context, task *Task[tickArgs]) error {
		mu.Lock()
		seen[triggerOf(t, task.ID()).UnixMilli()]++
		mu.Unlock()
		return nil
	})
	srv := NewServer(client, ServerConfig{Queues: map[string]int{"default": 1}, Concurrency: 8})
	if err := srv.Start(t.Context(), mux); err != nil {
		t.Fatalf("server start: %v", err)
	}
	t.Cleanup(func() { srv.Shutdown(context.Background()) })

	newSched := func() *Scheduler {
		s := NewScheduler(client, SchedulerConfig{LeaderTTL: 500 * time.Millisecond})
		if err := RegisterInterval(s, 100*time.Millisecond, tickArgs{}); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := s.Start(t.Context()); err != nil {
			t.Fatalf("start: %v", err)
		}
		t.Cleanup(func() { s.Shutdown(context.Background()) })
		return s
	}
	s1, s2 := newSched(), newSched()
	time.Sleep(1500 * time.Millisecond)
	leader, follower := s1, s2
	if !s1.isLeader.Load() {
		leader, follower = s2, s1
	}
	leader.Shutdown(context.Background())
	count := func() int { mu.Lock(); defer mu.Unlock(); return len(seen) }
	before := count()
	waitFor(t, 3*time.Second, "the follower to keep the schedule going", func() bool { return count() >= before+10 })
	follower.Shutdown(context.Background())
	time.Sleep(200 * time.Millisecond) // let in-flight runs finish

	mu.Lock()
	defer mu.Unlock()
	for trigger, n := range seen {
		if n > 1 {
			t.Errorf("trigger %d ran %d times, want once", trigger, n)
		}
	}
}

// The leader keeps lastFired in memory and writes it back at most once a
// second, however short the period.
func TestScheduler_SavesLastFiredAtMostOncePerSecond(t *testing.T) {
	client := testutil.NewRedis(t)
	ctx := context.Background()
	s := NewScheduler(client, SchedulerConfig{})
	if err := RegisterInterval(s, 100*time.Millisecond, tickArgs{}); err != nil {
		t.Fatalf("register: %v", err)
	}
	e := s.entries[0]
	e.known = true
	for _, step := range []struct{ at, last, want int64 }{
		{0, 100, 100},       // the first change is written at once
		{500, 600, 100},     // half a second later it stays in memory
		{999, 1000, 100},    //
		{1000, 1100, 1100},  // a second after the last write
		{-3000, 1200, 1200}, // a clock stepped back writes at once
	} {
		e.last = ms(step.last)
		s.saveLastFired(ctx, e, ms(step.at))
		got, err := client.Get(ctx, base.ScheduleLastFiredKey(e.id)).Int64()
		if err != nil || got != ms(step.want).UnixMilli() {
			t.Errorf("at S+%dms: stored S+%dms err=%v, want S+%dms", step.at, got-ms(0).UnixMilli(), err, step.want)
		}
	}
}

// A renewal after the lease could have lapsed starts a new term, which reads
// lastFired from Redis again; until it is renewed, the leader fires nothing.
func TestScheduler_LapsedLeaseStartsNewTerm(t *testing.T) {
	client := testutil.NewRedis(t)
	ctx := context.Background()
	s := NewScheduler(client, SchedulerConfig{LeaderTTL: time.Second})
	if err := RegisterInterval(s, time.Second, tickArgs{}); err != nil {
		t.Fatalf("register: %v", err)
	}
	e := s.entries[0]
	if !s.tryElect(ctx) {
		t.Fatal("the first election must start a term")
	}
	e.known = true
	if s.tryElect(ctx) || !e.known {
		t.Error("a renewal within the lease must keep the term")
	}
	s.leaseUntil = time.Now().Add(-time.Millisecond) // as if paused past the lease
	if !s.tryElect(ctx) || e.known {
		t.Error("a renewal after the lease lapsed must start a new term")
	}

	// Paused past the lease while another instance took over: due triggers
	// are not fired, and the instance finds out it no longer leads.
	e.known, e.last = true, time.Now().Add(-2*time.Second)
	s.leaseUntil = time.Now().Add(-time.Millisecond)
	client.Set(ctx, base.LeaderKey(), "other", time.Minute)
	s.check(ctx)
	if s.isLeader.Load() {
		t.Error("still leader after another instance took the lock")
	}
	if n := client.XLen(ctx, base.StreamKey("default")).Val(); n != 0 {
		t.Errorf("enqueued %d tasks on a lapsed lease, want none", n)
	}
}

// After an upgrade the leader carries a schedule's place over from the v1.3
// key (unix seconds): the trigger due while the schedulers were down fires on
// the schedule's old grid, and the legacy key is replaced by the new one.
func TestScheduler_MigratesLegacyLastFired(t *testing.T) {
	client := testutil.NewRedis(t)
	ctx := context.Background()
	s := NewScheduler(client, SchedulerConfig{LeaderTTL: 500 * time.Millisecond})
	if err := RegisterInterval(s, time.Hour, tickArgs{}); err != nil {
		t.Fatalf("register: %v", err)
	}
	id := s.entries[0].id
	last := time.Now().Add(-time.Hour - 3*time.Second).Truncate(time.Second)
	client.Set(ctx, base.LegacyScheduleLastFiredKey(id), last.Unix(), 0)
	if err := s.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { s.Shutdown(context.Background()) })

	want := last.Add(time.Hour)
	taskKey := base.TaskKey("default", fmt.Sprintf("%s:%d", id, want.UnixMilli()))
	waitFor(t, 3*time.Second, "the trigger due during the downtime", func() bool {
		return client.Exists(ctx, taskKey).Val() == 1
	})
	waitFor(t, 3*time.Second, "lastFired under the new key", func() bool {
		v, err := client.Get(ctx, base.ScheduleLastFiredKey(id)).Int64()
		return err == nil && v == want.UnixMilli()
	})
	if n := client.Exists(ctx, base.LegacyScheduleLastFiredKey(id)).Val(); n != 0 {
		t.Error("legacy lastFired key survived the migration")
	}
}
