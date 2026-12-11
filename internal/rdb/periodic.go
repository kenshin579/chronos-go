package rdb

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/kenshin579/chronos-go/internal/base"
)

// ErrPreviousUnfinished is returned by EnqueuePeriodicExclusive when the task
// the schedule's previous trigger enqueued has not reached a terminal state, so
// this trigger was skipped.
var ErrPreviousUnfinished = errors.New("chronos: previous run of the schedule has not finished")

// enqueuePeriodicCmd acquires a per-trigger dedup key (SET NX PX) and, only on
// success, stores the task and appends it to the stream. Returns -1 if the
// trigger was already enqueued. Unlike the unique lock, the dedup key is NOT
// recorded on the task, so it is never released early — it expires by TTL only,
// which is what fences a split-brain / late leader from re-enqueueing the same
// trigger.
// On success it also clears any stale completed/archived ZSET entry left by a
// previous task with the same ID — otherwise the janitor would later delete the
// new task's hash when the stale entry expires.
//
// With ARGV[5] == "1" the schedule is exclusive: KEYS[6] records the task the
// last enqueued trigger created, and while that task's state is anything but
// completed or archived the trigger is skipped (counted in KEYS[6] "skipped",
// returns -2). A task hash that no longer exists counts as finished. The dedup
// key is set before the check on purpose: a skipped trigger stays fenced, so a
// late leader cannot enqueue it after the previous run finishes. The previous
// task's key is built from ARGV[6] (the queue's task key prefix) + its ID, which
// keeps it in the queue's slot — the same pattern forwardCmd uses.
// KEYS[1] dedup key, KEYS[2] task hash, KEYS[3] stream,
// KEYS[4] completed zset, KEYS[5] archived zset, KEYS[6] schedule run hash (exclusive only).
// ARGV[1] taskID, ARGV[2] dedup ttl millis, ARGV[3] encoded msg, ARGV[4] state,
// ARGV[5] "1" if exclusive, ARGV[6] task key prefix, ARGV[7] completed state, ARGV[8] archived state.
var enqueuePeriodicCmd = redis.NewScript(`
if redis.call("SET", KEYS[1], "1", "NX", "PX", tonumber(ARGV[2])) == false then
  return -1
end
local exclusive = ARGV[5] == "1"
if exclusive then
  local prev = redis.call("HGET", KEYS[6], "task")
  if prev then
    local st = redis.call("HGET", ARGV[6] .. prev, "state")
    if st and st ~= ARGV[7] and st ~= ARGV[8] then
      redis.call("HINCRBY", KEYS[6], "skipped", 1)
      return -2
    end
  end
end
redis.call("HSET", KEYS[2], "msg", ARGV[3], "state", ARGV[4])
redis.call("XADD", KEYS[3], "*", "task_id", ARGV[1])
redis.call("ZREM", KEYS[4], ARGV[1])
redis.call("ZREM", KEYS[5], ARGV[1])
if exclusive then
  redis.call("HSET", KEYS[6], "task", ARGV[1])
end
return 1
`)

// EnqueuePeriodic enqueues a scheduled trigger's task exactly once per
// triggerID. Returns ErrDuplicateTask if the trigger was already enqueued (by
// this or another instance). The dedup key is derived from triggerID here so it
// is always built under this RDB's namespace.
func (r *RDB) EnqueuePeriodic(ctx context.Context, msg *base.TaskMessage, triggerID string, dedupTTL time.Duration) error {
	return r.enqueuePeriodic(ctx, msg, triggerID, "", dedupTTL)
}

// EnqueuePeriodicExclusive is EnqueuePeriodic for a schedule that must not
// overlap itself: it also returns ErrPreviousUnfinished, without enqueueing,
// while the task the schedule's previous trigger enqueued exists and is neither
// completed nor archived (pending, active, waiting to retry). The skip is
// counted (see SkippedTriggers).
func (r *RDB) EnqueuePeriodicExclusive(ctx context.Context, msg *base.TaskMessage, triggerID, scheduleID string, dedupTTL time.Duration) error {
	return r.enqueuePeriodic(ctx, msg, triggerID, scheduleID, dedupTTL)
}

// enqueuePeriodic runs enqueuePeriodicCmd; a non-empty scheduleID makes it exclusive.
func (r *RDB) enqueuePeriodic(ctx context.Context, msg *base.TaskMessage, triggerID, scheduleID string, dedupTTL time.Duration) error {
	dedupKey := r.keys.PeriodicDedupKey(msg.Queue, triggerID)
	msg.State = base.StatePending
	encoded, err := base.EncodeMessage(msg)
	if err != nil {
		return err
	}
	if err := r.registerQueue(ctx, msg.Queue); err != nil {
		return err
	}
	ms := max(dedupTTL.Milliseconds(), 1)
	keys := []string{
		dedupKey, r.keys.TaskKey(msg.Queue, msg.ID), r.keys.StreamKey(msg.Queue),
		r.keys.CompletedKey(msg.Queue), r.keys.ArchivedKey(msg.Queue),
	}
	exclusive := "0"
	if scheduleID != "" {
		exclusive = "1"
		keys = append(keys, r.keys.ScheduleRunKey(msg.Queue, scheduleID))
	}
	res, err := enqueuePeriodicCmd.Run(ctx, r.client, keys, msg.ID, ms, encoded, int(base.StatePending),
		exclusive, r.keys.TaskKeyPrefix(msg.Queue), int(base.StateCompleted), int(base.StateArchived)).Int()
	if err != nil {
		return err
	}
	switch res {
	case -1:
		return ErrDuplicateTask
	case -2:
		return ErrPreviousUnfinished
	}
	return nil
}

// SkippedTriggers returns, per schedule ID, how many triggers an exclusive
// schedule has skipped because its previous run had not finished. Schedules
// that never skipped (or are not exclusive) map to 0. Each schedule's counter
// lives in its own queue's slot, so the reads are pipelined single-key commands.
func (r *RDB) SkippedTriggers(ctx context.Context, scheds []ScheduleMeta) (map[string]int64, error) {
	out := make(map[string]int64, len(scheds))
	if len(scheds) == 0 {
		return out, nil
	}
	pipe := r.client.Pipeline()
	cmds := make([]*redis.StringCmd, len(scheds))
	for i, m := range scheds {
		cmds[i] = pipe.HGet(ctx, r.keys.ScheduleRunKey(m.Queue, m.ID), "skipped")
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	for i, m := range scheds {
		n, err := cmds[i].Int64()
		if err != nil && !errors.Is(err, redis.Nil) {
			return nil, err
		}
		out[m.ID] = n
	}
	return out, nil
}

// SetLastFired records the trigger a schedule last fired, in unix milliseconds.
func (r *RDB) SetLastFired(ctx context.Context, scheduleID string, when time.Time) error {
	return r.client.Set(ctx, r.keys.ScheduleLastFiredKey(scheduleID), when.UnixMilli(), 0).Err()
}

// GetLastFired returns the trigger a schedule last fired. ok is false if unset.
// A schedule last fired by v1.3 or earlier has only the legacy key; its value
// is carried over to the new key here (see migrateLastFired).
func (r *RDB) GetLastFired(ctx context.Context, scheduleID string) (time.Time, bool, error) {
	ms, err := r.client.Get(ctx, r.keys.ScheduleLastFiredKey(scheduleID)).Int64()
	if errors.Is(err, redis.Nil) {
		return r.migrateLastFired(ctx, scheduleID)
	}
	if err != nil {
		return time.Time{}, false, err
	}
	return time.UnixMilli(ms), true, nil
}

// migrateLastFired moves a schedule's lastFired from the legacy key (unix
// seconds) to the new one (unix milliseconds) and deletes the legacy key, so a
// schedule keeps its place across the upgrade: an interval keeps its phase and
// a trigger due while the schedulers were down still fires. Only single-key
// commands, since both keys are global. SETNX keeps a value another leader has
// already written. Remove in v1.5.0.
func (r *RDB) migrateLastFired(ctx context.Context, scheduleID string) (time.Time, bool, error) {
	legacyKey := r.keys.LegacyScheduleLastFiredKey(scheduleID)
	sec, err := r.client.Get(ctx, legacyKey).Int64()
	if errors.Is(err, redis.Nil) {
		return time.Time{}, false, nil // never fired, under either key
	}
	if err != nil {
		return time.Time{}, false, err
	}
	last := time.Unix(sec, 0)
	key := r.keys.ScheduleLastFiredKey(scheduleID)
	set, err := r.client.SetNX(ctx, key, last.UnixMilli(), 0).Result()
	if err != nil {
		return time.Time{}, false, err
	}
	if !set {
		ms, err := r.client.Get(ctx, key).Int64()
		if err != nil {
			return time.Time{}, false, err
		}
		last = time.UnixMilli(ms)
	}
	return last, true, r.client.Del(ctx, legacyKey).Err()
}
