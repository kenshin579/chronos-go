package chronos

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/robfig/cron/v3"

	"github.com/kenshin579/chronos-go/internal/base"
	"github.com/kenshin579/chronos-go/internal/rdb"
)

// SchedulerConfig configures a Scheduler.
type SchedulerConfig struct {
	// Location is the timezone in which cron schedules are evaluated. Defaults to
	// time.Local. A CRON_TZ=/TZ= prefix on an individual spec takes precedence over
	// this for that schedule.
	Location *time.Location
	// Logger receives operational logs. Defaults to slog.Default().
	Logger *slog.Logger
	// LeaderTTL is how long a leadership term lasts before it must be renewed.
	// Defaults to 5s. Failover happens within ~LeaderTTL of a leader dying.
	LeaderTTL time.Duration
}

// scheduleEntry is one registered cron/interval job.
type scheduleEntry struct {
	id        string // stable ID: "<kind>:<spec>"
	kind      string
	spec      string // human-readable schedule spec ("@every 30s" / cron 5-field)
	payload   []byte
	queue     string
	maxRetry  int
	noArch    bool
	misfire   MisfirePolicy
	retention time.Duration
	schedule  cronSchedule
	// skipIfRunning skips a trigger while the previous trigger's task is
	// unfinished (WithSkipIfStillRunning).
	skipIfRunning bool

	// The leader's view of the schedule's lastFired during one term, touched
	// only by the run goroutine (see fireDue): last is the trigger it last
	// fired, known whether last is valid this term, saved the value last
	// written to Redis and savedAt when.
	last    time.Time
	known   bool
	saved   time.Time
	savedAt time.Time
}

// Scheduler registers periodic jobs and, on whichever instance is elected
// leader, enqueues their due triggers. Every instance may call Start; only the
// leader enqueues, and deterministic dedup keys prevent double-enqueue during
// leader handover.
type Scheduler struct {
	rdb      *rdb.RDB
	cfg      SchedulerConfig
	instance string
	logger   *slog.Logger

	entries  []*scheduleEntry
	isLeader atomic.Bool
	// leaseUntil is the earliest the leadership lock can expire: the start of
	// the last successful acquire or renew plus LeaderTTL. Touched only by the
	// run goroutine.
	leaseUntil time.Time
	wg         sync.WaitGroup
	cancel     context.CancelFunc
}

// NewScheduler returns a Scheduler backed by the given Redis client.
func NewScheduler(r redis.UniversalClient, cfg SchedulerConfig) *Scheduler {
	return newScheduler(r, cfg, base.DefaultKeys)
}

// newScheduler applies the config defaults and builds a Scheduler reading and
// writing under the given key layout — most importantly its leader lock, which
// is what two deployments on one Redis database contend for. NewScheduler and
// Namespace.NewScheduler both go through it.
func newScheduler(r redis.UniversalClient, cfg SchedulerConfig, keys base.Keys) *Scheduler {
	if cfg.Location == nil {
		cfg.Location = time.Local
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.LeaderTTL <= 0 {
		cfg.LeaderTTL = 5 * time.Second
	}
	return &Scheduler{
		rdb:      rdb.NewRDB(r, keys),
		cfg:      cfg,
		instance: newInstanceID(),
		logger:   cfg.Logger,
	}
}

// register adds an entry after resolving options. It rejects, and does not
// add, an entry with an option a schedule cannot honor.
func (s *Scheduler) register(spec string, sched cronSchedule, kind string, payload []byte, opts []Option) error {
	o := enqueueOptions{queue: DefaultQueue, maxRetry: DefaultMaxRetry}
	for _, opt := range opts {
		opt.apply(&o)
	}
	if err := o.errForSchedule(); err != nil {
		return err
	}
	// The schedule ID must disambiguate jobs that share a kind and spec but differ
	// by queue or payload — otherwise their dedup keys, task keys, and lastFired
	// keys collide and all but one job would be silently dropped.
	sum := sha256.Sum256(append([]byte(o.queue+"\x00"), payload...))
	id := fmt.Sprintf("%s:%s#%x", kind, spec, sum[:8])
	s.entries = append(s.entries, &scheduleEntry{
		id: id, kind: kind, spec: spec, payload: payload, queue: o.queue,
		maxRetry: o.maxRetry, noArch: o.noArchive, misfire: o.misfire,
		retention: o.retention, schedule: sched, skipIfRunning: o.skipIfRunning,
	})
	return nil
}

// minInterval is the shortest period an interval schedule accepts. Measured
// with the real scheduler (README, "Sub-second schedules"), ten 50ms schedules
// due at once lost no trigger in 10 minutes on macOS or on Linux, while 20ms
// and below lost some. Below it, a leader that stalls for longer than a period
// merges the triggers in between into one.
const minInterval = 50 * time.Millisecond

// validateInterval checks an interval schedule's period: at least minInterval,
// and a whole number of milliseconds, since triggers are tracked in unix
// milliseconds. The error has no "chronos:" prefix; callers add one with their
// context.
func validateInterval(d time.Duration) error {
	if d < minInterval {
		return fmt.Errorf("interval must be >= %v, got %v", minInterval, d)
	}
	if d%time.Millisecond != 0 {
		return fmt.Errorf("interval must be a whole number of milliseconds, got %v (triggers are tracked in milliseconds)", d)
	}
	return nil
}

// everyInterval returns the period of an "@every <duration>" cron spec, after
// an optional CRON_TZ= / TZ= prefix, and whether spec is one. Call it only on a
// spec cron has already parsed, so the duration is known to be valid.
func everyInterval(spec string) (time.Duration, bool) {
	s := strings.TrimSpace(spec)
	if strings.HasPrefix(s, "CRON_TZ=") || strings.HasPrefix(s, "TZ=") {
		_, rest, ok := strings.Cut(s, " ")
		if !ok {
			return 0, false
		}
		s = strings.TrimSpace(rest)
	}
	rest, ok := strings.CutPrefix(s, "@every ")
	if !ok {
		return 0, false
	}
	d, err := time.ParseDuration(strings.TrimSpace(rest))
	if err != nil {
		return 0, false
	}
	return d, true
}

// RegisterInterval registers args to be enqueued every interval. The interval
// must be at least 50ms and a whole number of milliseconds. Triggers fall on a
// grid that starts at a whole second, so a 250ms schedule fires at .000, .250,
// .500 and .750 of each second.
// WithTaskID, WithUnique, WithProcessIn and WithProcessAt are rejected: a
// schedule owns its task IDs and enqueues each trigger at its trigger time.
// Register all schedules before calling Start (registration is not concurrency-
// safe with the running check loop).
func RegisterInterval[T TaskArgs](s *Scheduler, interval time.Duration, args T, opts ...Option) error {
	if err := validateInterval(interval); err != nil {
		return fmt.Errorf("chronos: %w", err)
	}
	payload, err := encodeArgs(args)
	if err != nil {
		return err
	}
	var zero T
	return s.register("@every "+interval.String(), every{interval}, zero.Kind(), payload, opts)
}

// RegisterCron registers args to be enqueued on a standard 5-field cron spec.
// An "@every <duration>" spec follows RegisterInterval's rules, and the same
// options are rejected.
func RegisterCron[T TaskArgs](s *Scheduler, spec string, args T, opts ...Option) error {
	sched, err := cron.ParseStandard(spec)
	if err != nil {
		return fmt.Errorf("chronos: invalid cron spec %q: %w", spec, err)
	}
	if d, ok := everyInterval(spec); ok {
		if err := validateInterval(d); err != nil {
			return fmt.Errorf("chronos: invalid cron spec %q: %w", spec, err)
		}
		// cron's own @every rounds a sub-second period up to 1s; RegisterInterval's
		// schedule keeps it. A zone prefix has no effect on an interval.
		sched = every{d}
	}
	// robfig/cron defaults SpecSchedule.Location to time.Local for a spec without a
	// CRON_TZ=/TZ= prefix, and SpecSchedule.Next evaluates in that Location — so
	// SchedulerConfig.Location would otherwise be ignored. Apply cfg.Location when the
	// spec did not set its own zone (an explicit CRON_TZ leaves Location != time.Local
	// and is preserved).
	// (A spec that explicitly asks for CRON_TZ=Local is indistinguishable from a
	// no-zone spec and will use cfg.Location — an acceptable corner case.)
	if ss, ok := sched.(*cron.SpecSchedule); ok && ss.Location == time.Local {
		ss.Location = s.cfg.Location
	}
	payload, err := encodeArgs(args)
	if err != nil {
		return err
	}
	var zero T
	return s.register(spec, sched, zero.Kind(), payload, opts)
}

// Start launches leader election and the check loop. Safe to call on every
// instance; only the leader enqueues. Register all schedules before Start.
//
// For correct cross-instance behavior, every instance must register the same
// schedules with the same SchedulerConfig.Location and have reasonably
// synchronized clocks: the deterministic dedup key is derived from the computed
// trigger instant, so divergent timezones or badly skewed clocks could let two
// instances treat the same logical trigger as different ones.
func (s *Scheduler) Start(ctx context.Context) error {
	// Publish this instance's schedules to the global registry so inspectors
	// can list registered-but-never-fired schedules. Deterministic IDs make
	// concurrent registration from many instances an idempotent overwrite.
	// Failure is non-fatal: scheduling works without the registry.
	if err := s.rdb.RegisterSchedules(ctx, s.scheduleMetas()); err != nil {
		s.logger.Error("chronos: schedule registry write failed", "error", err)
	}
	s.pruneRegistry(ctx)

	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.wg.Add(1)
	go s.run(runCtx)
	return nil
}

// scheduleMetas snapshots the registered schedules as registry entries.
func (s *Scheduler) scheduleMetas() []rdb.ScheduleMeta {
	metas := make([]rdb.ScheduleMeta, 0, len(s.entries))
	for _, e := range s.entries {
		metas = append(metas, rdb.ScheduleMeta{ID: e.id, Kind: e.kind, Queue: e.queue, Spec: e.spec})
	}
	return metas
}

// scheduleIDs lists the registered schedule IDs (for registry heartbeats).
func (s *Scheduler) scheduleIDs() []string {
	ids := make([]string, 0, len(s.entries))
	for _, e := range s.entries {
		ids = append(ids, e.id)
	}
	return ids
}

// pruneRegistry drops registry entries this scheduler no longer registers that
// have gone stale by the Inspector's definition, so a changed cron spec does not
// strand its old ID forever. Best-effort: scheduling works without the registry.
func (s *Scheduler) pruneRegistry(ctx context.Context) {
	n, err := s.rdb.PruneSchedules(ctx, s.scheduleIDs(), time.Now().Add(-staleAfter))
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Debug("chronos: schedule registry prune failed", "error", err)
		}
		return
	}
	if n > 0 {
		s.logger.Info("chronos: pruned stale schedule registry entries", "count", n)
	}
}

// maxCheckWait is the longest the leader waits between checks: how late it
// notices a schedule after taking over, or retries a trigger whose enqueue
// failed.
const maxCheckWait = time.Second

// lastFiredSaveEvery is how often, at most, the leader writes a schedule's
// lastFired back to Redis. A new leader reads a value about this old at most.
const lastFiredSaveEvery = time.Second

// run drives leadership renewal and, while leader, the check loop.
func (s *Scheduler) run(ctx context.Context) {
	defer s.wg.Done()

	// Renew at LeaderTTL/2, clamped to 20s so the registry heartbeat below
	// always beats the Inspector's staleAfter (1 minute) even with a large TTL.
	renewEvery := s.cfg.LeaderTTL / 2
	if renewEvery > 20*time.Second {
		renewEvery = 20 * time.Second
	}
	renew := time.NewTicker(renewEvery)
	defer renew.Stop()

	sub := s.rdb.SubscribeResign(ctx)
	defer sub.Close()
	resign := sub.Channel()

	s.tryElect(ctx) // attempt leadership immediately
	// A timer re-armed after each check for the earliest next trigger, so a
	// trigger is enqueued as soon as it is due. The first check is now.
	check := time.NewTimer(0)
	defer check.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-renew.C:
			if s.tryElect(ctx) {
				check.Reset(0)
			}
			// Registry heartbeat: refresh last_seen so inspectors can tell
			// live schedules from stale leftovers. Best-effort.
			if err := s.rdb.TouchSchedules(ctx, s.scheduleIDs()); err != nil && ctx.Err() == nil {
				s.logger.Debug("chronos: schedule registry touch failed", "error", err)
			}
			// Prune here too, not just at Start: during a rolling deploy the
			// previous version's entries are still fresh when this instance
			// starts, and only go stale once that pod exits.
			s.pruneRegistry(ctx)
		case <-resign:
			// A leader resigned; try to take over right away.
			if s.tryElect(ctx) {
				check.Reset(0)
			}
		case <-check.C:
			check.Reset(s.check(ctx))
		}
	}
}

// tryElect acquires or renews leadership and reports whether this call began
// a new term. A renewal that starts after the previous lease could have
// expired begins one too: another instance may have led in between, so the
// lastFired this one holds in memory is dropped and read again.
//
// It is a no-op once the scheduler is shutting down, so it cannot re-acquire
// the lock this instance just resigned (which would strand leadership on a
// dying instance until TTL expiry).
func (s *Scheduler) tryElect(ctx context.Context) (newTerm bool) {
	if ctx.Err() != nil {
		return false
	}
	start := time.Now()
	ok, err := s.rdb.AcquireOrRenewLeadership(ctx, s.instance, s.cfg.LeaderTTL)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Error("chronos: leadership renew failed", "error", err)
		}
		return false
	}
	if !ok {
		s.isLeader.Store(false)
		return false
	}
	newTerm = !s.isLeader.Load() || !start.Before(s.leaseUntil)
	s.leaseUntil = start.Add(s.cfg.LeaderTTL)
	if newTerm {
		for _, e := range s.entries {
			e.known = false
		}
		if !s.isLeader.Swap(true) {
			s.logger.Info("chronos: became scheduler leader", "instance", s.instance)
		}
	}
	return newTerm
}

// holdsLease reports whether this instance is the leader and its lock cannot
// have expired yet.
func (s *Scheduler) holdsLease() bool {
	return s.isLeader.Load() && time.Now().Before(s.leaseUntil)
}

// check fires what is due if this instance leads, and returns how long to wait
// before the next check. A leader whose lease may have run out (a renewal held
// up, or the process paused) renews before firing, so it never fires on a
// term that has already passed to another instance.
func (s *Scheduler) check(ctx context.Context) time.Duration {
	if !s.isLeader.Load() {
		return maxCheckWait
	}
	if !s.holdsLease() {
		s.tryElect(ctx)
		if !s.holdsLease() {
			return maxCheckWait
		}
	}
	wake := s.fireDue(ctx)
	return min(max(time.Until(wake), 0), maxCheckWait)
}

// fireDue enqueues every entry's due trigger, applying the misfire policy, and
// returns the earliest next trigger among them, at most maxCheckWait away.
//
// lastFired is read from Redis once per leadership term and then kept in
// memory, and written back at most once per lastFiredSaveEvery, so a trigger
// costs one round trip (its enqueue) however short the period. A new leader
// may read a value up to a second old and recompute triggers the previous
// leader already fired; their dedup keys, which live 10×LeaderTTL, stop them
// from being enqueued twice.
func (s *Scheduler) fireDue(ctx context.Context) time.Time {
	now := time.Now().In(s.cfg.Location)
	wake := now.Add(maxCheckWait)
	for _, e := range s.entries {
		if !s.loadLastFired(ctx, e, now) {
			continue // read failed: retried at the next check
		}
		fires, newLast := computeFires(e.schedule, e.last, now, e.misfire)

		// If a real (non-duplicate) enqueue error occurs, do NOT advance
		// lastFired: leaving it put lets the next check retry the trigger
		// instead of silently losing it. A duplicate means it was already
		// enqueued (by this or another leader), so advancing past it is correct.
		failed := false
		for _, trigger := range fires {
			err := s.enqueueTrigger(ctx, e, trigger)
			if err == nil || errors.Is(err, rdb.ErrDuplicateTask) {
				continue
			}
			// Skipped on purpose (WithSkipIfStillRunning): handled like a
			// duplicate, so lastFired advances past it. Debug, because a long
			// run of a short-period job skips on every check.
			if errors.Is(err, rdb.ErrPreviousUnfinished) {
				s.logger.Debug("chronos: trigger skipped; previous run unfinished",
					"schedule", e.id, "trigger", trigger)
				continue
			}
			failed = true
			if ctx.Err() == nil {
				s.logger.Error("chronos: schedule enqueue failed", "schedule", e.id, "error", err)
			}
		}
		if failed {
			continue
		}
		e.last = newLast
		s.saveLastFired(ctx, e, now)
		if next := e.schedule.Next(e.last); !next.IsZero() && next.Before(wake) {
			wake = next
		}
	}
	return wake
}

// loadLastFired makes e.last valid for this term, reading it from Redis the
// first time. A schedule that has never fired starts from its baseline, which
// is persisted at once so that a later leader does not move it. It reports
// false if the read failed.
func (s *Scheduler) loadLastFired(ctx context.Context, e *scheduleEntry, now time.Time) bool {
	if e.known {
		return true
	}
	last, ok, err := s.rdb.GetLastFired(ctx, e.id)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Error("chronos: get lastFired failed", "schedule", e.id, "error", err)
		}
		return false
	}
	e.known, e.savedAt = true, time.Time{}
	if ok {
		e.last, e.saved = last, last
		return true
	}
	e.last, e.saved = baseline(e.schedule, now), time.Time{}
	s.saveLastFired(ctx, e, now)
	return true
}

// saveLastFired writes e.last to Redis if it changed, at most once per
// lastFiredSaveEvery. A failed write is retried at the next check.
func (s *Scheduler) saveLastFired(ctx context.Context, e *scheduleEntry, now time.Time) {
	if e.last.Equal(e.saved) {
		return
	}
	if since := now.Sub(e.savedAt); since >= 0 && since < lastFiredSaveEvery {
		return // a clock stepped back (since < 0) saves at once
	}
	if err := s.rdb.SetLastFired(ctx, e.id, e.last); err != nil {
		if ctx.Err() == nil {
			s.logger.Error("chronos: set lastFired failed", "schedule", e.id, "error", err)
		}
		return
	}
	e.saved, e.savedAt = e.last, now
}

// enqueueTrigger enqueues one trigger with a deterministic dedup key so the same
// (schedule, trigger-time) is enqueued at most once cluster-wide.
func (s *Scheduler) enqueueTrigger(ctx context.Context, e *scheduleEntry, trigger time.Time) error {
	triggerID := fmt.Sprintf("%s:%d", e.id, trigger.UnixMilli())
	msg := &base.TaskMessage{
		ID: triggerID, Kind: e.kind, Payload: e.payload, Queue: e.queue,
		MaxRetry: e.maxRetry, NoArchive: e.noArch,
		Retention: int64(e.retention / time.Second),
	}
	// Dedup key lives well beyond a leader-handover window but not forever.
	dedupTTL := 10 * s.cfg.LeaderTTL
	if !e.skipIfRunning {
		return s.rdb.EnqueuePeriodic(ctx, msg, triggerID, dedupTTL)
	}
	// A retry must start before the next trigger: past it, the run is
	// dead-lettered so it cannot hold that trigger off (see server retry).
	msg.RetryUntilMs = e.schedule.Next(trigger).UnixMilli()
	return s.rdb.EnqueuePeriodicExclusive(ctx, msg, triggerID, e.id, dedupTTL)
}

// Shutdown stops the scheduler; if this instance is the leader it resigns so a
// follower can take over immediately.
func (s *Scheduler) Shutdown(ctx context.Context) error {
	if s.cancel != nil {
		s.cancel()
	}
	if s.isLeader.Load() {
		_ = s.rdb.ResignLeadership(context.WithoutCancel(ctx), s.instance)
	}
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func newInstanceID() string { return uuid.NewString() }
