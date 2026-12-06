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
	wg       sync.WaitGroup
	cancel   context.CancelFunc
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

// validateInterval checks an interval schedule's period: at least 1s, since a
// sub-second schedule cannot survive leader failover, and whole seconds, since
// triggers are tracked in unix seconds (1500ms would run every 1s). The error
// has no "chronos:" prefix; callers add one with their context.
func validateInterval(d time.Duration) error {
	if d < time.Second {
		return errors.New("interval must be >= 1s (sub-second schedules cannot survive leader failover)")
	}
	if d%time.Second != 0 {
		return fmt.Errorf("interval must be a whole number of seconds, got %v (triggers are tracked in whole seconds)", d)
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
// must be at least 1s and a whole number of seconds (1500ms is rejected).
// WithTaskID, WithUnique, WithProcessIn and WithProcessAt are rejected: a
// schedule owns its task IDs and enqueues each trigger at its trigger time.
// Register all schedules before calling Start (registration is not concurrency-
// safe with the running tick loop).
func RegisterInterval[T TaskArgs](s *Scheduler, interval time.Duration, args T, opts ...Option) error {
	if err := validateInterval(interval); err != nil {
		return fmt.Errorf("chronos: %w", err)
	}
	payload, err := encodeArgs(args)
	if err != nil {
		return err
	}
	var zero T
	return s.register("@every "+interval.String(), cron.Every(interval), zero.Kind(), payload, opts)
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

// Start launches leader election and the tick loop. Safe to call on every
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

// tickOffset places the leader's tick this long after each whole second.
// Triggers fall on whole seconds, so a tick just after one has about 0.9s of
// slack before a delayed tick would cross two boundaries at once — a gap that
// MisfireSkip resolves by dropping triggers. An unaligned ticker's phase was
// set by the moment Start ran; landing just before a second, a few ms of delay
// (the renewal work below shares the loop) dropped two 1s triggers in a row.
// The offset also keeps the tick clear of small clock skew between instances.
const tickOffset = 100 * time.Millisecond

// nextTick returns the first whole second + tickOffset strictly after now.
func nextTick(now time.Time) time.Time {
	t := now.Truncate(time.Second).Add(tickOffset)
	if !t.After(now) {
		t = t.Add(time.Second)
	}
	return t
}

// run drives leadership renewal and, while leader, the tick loop.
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
	// A timer re-armed each round, not a ticker: it keeps the tick at
	// tickOffset past the second whatever moment this loop started at.
	tick := time.NewTimer(time.Until(nextTick(time.Now())))
	defer tick.Stop()

	sub := s.rdb.SubscribeResign(ctx)
	defer sub.Close()
	resign := sub.Channel()

	s.tryElect(ctx) // attempt leadership immediately

	for {
		select {
		case <-ctx.Done():
			return
		case <-renew.C:
			s.tryElect(ctx)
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
			s.tryElect(ctx)
		case <-tick.C:
			if s.isLeader.Load() {
				s.fireDue(ctx)
			}
			tick.Reset(time.Until(nextTick(time.Now())))
		}
	}
}

// tryElect acquires or renews leadership. It is a no-op once the scheduler is
// shutting down, so it cannot re-acquire the lock this instance just resigned
// (which would strand leadership on a dying instance until TTL expiry).
func (s *Scheduler) tryElect(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	ok, err := s.rdb.AcquireOrRenewLeadership(ctx, s.instance, s.cfg.LeaderTTL)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Error("chronos: leadership renew failed", "error", err)
		}
		return
	}
	if ok && !s.isLeader.Swap(true) {
		s.logger.Info("chronos: became scheduler leader", "instance", s.instance)
	} else if !ok {
		s.isLeader.Store(false)
	}
}

// fireDue enqueues all due triggers for every entry, applying the misfire policy.
func (s *Scheduler) fireDue(ctx context.Context) {
	now := time.Now().In(s.cfg.Location)
	for _, e := range s.entries {
		last := s.lastFiredOrInit(ctx, e, now)
		fires, newLast := computeFires(e.schedule, last, now, e.misfire)

		// If a real (non-duplicate) enqueue error occurs, do NOT advance
		// lastFired: leaving it put lets the next tick retry the trigger instead
		// of silently losing it. A duplicate means it was already enqueued
		// (by this or another leader), so advancing past it is correct.
		failed := false
		for _, trigger := range fires {
			err := s.enqueueTrigger(ctx, e, trigger)
			if err == nil || errors.Is(err, rdb.ErrDuplicateTask) {
				continue
			}
			// Skipped on purpose (WithSkipIfStillRunning): handled like a
			// duplicate, so lastFired advances past it. Debug, because a long
			// run of a short-period job skips on every tick.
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
		if !newLast.Equal(last) {
			if err := s.rdb.SetLastFired(ctx, e.id, newLast); err != nil && ctx.Err() == nil {
				s.logger.Error("chronos: set lastFired failed", "schedule", e.id, "error", err)
			}
		}
	}
}

// lastFiredOrInit returns the persisted lastFired for an entry. The first time a
// schedule is ever seen it baselines at now (so there is no immediate catch-up
// fire) AND persists that baseline — otherwise every tick would re-initialize to
// now, making the next trigger perpetually in the future so the job never fires.
func (s *Scheduler) lastFiredOrInit(ctx context.Context, e *scheduleEntry, now time.Time) time.Time {
	last, ok, err := s.rdb.GetLastFired(ctx, e.id)
	if err == nil && ok {
		return last
	}
	if err := s.rdb.SetLastFired(ctx, e.id, now); err != nil && ctx.Err() == nil {
		s.logger.Error("chronos: init lastFired failed", "schedule", e.id, "error", err)
	}
	return now
}

// enqueueTrigger enqueues one trigger with a deterministic dedup key so the same
// (schedule, trigger-time) is enqueued at most once cluster-wide.
func (s *Scheduler) enqueueTrigger(ctx context.Context, e *scheduleEntry, trigger time.Time) error {
	triggerID := fmt.Sprintf("%s:%d", e.id, trigger.Unix())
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
	msg.RetryUntil = e.schedule.Next(trigger).Unix()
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
