package chronos

import "time"

// MisfirePolicy decides what happens when a schedule's triggers were missed
// (e.g. during a leader-election gap or downtime).
type MisfirePolicy int

const (
	// MisfireSkip (default) discards missed triggers and resumes on schedule.
	// When several triggers elapsed at once, the latest still fires if it is
	// less than a second late: it is the current trigger, seen on time, and
	// only the ones before it were missed. For a schedule whose period is a
	// second or less the latest trigger is always less than a period late, so
	// there MisfireSkip behaves exactly like MisfireFireOnce.
	MisfireSkip MisfirePolicy = iota
	// MisfireFireOnce fires exactly one catch-up trigger if any were missed.
	MisfireFireOnce
)

// cronSchedule is the minimal schedule interface computeFires needs. It matches
// robfig/cron's Schedule (Next returns the first activation time after t).
type cronSchedule interface {
	Next(time.Time) time.Time
}

// every is the schedule of every interval job, RegisterInterval and an
// "@every" cron spec alike: a trigger each period after the first. Unlike
// robfig/cron's ConstantDelaySchedule it keeps sub-second periods and does not
// round t to the second, so its triggers stay on the grid the first one set.
type every struct{ period time.Duration }

// Next returns the trigger one period after t.
func (e every) Next(t time.Time) time.Time { return t.Add(e.period) }

// latest returns the last trigger at or before now on the grid through last,
// in one division however long the gap. last itself if now is before the next.
func (e every) latest(last, now time.Time) time.Time {
	if now.Before(last) {
		return last
	}
	return last.Add(now.Sub(last) / e.period * e.period)
}

// baseline is the lastFired a schedule seen for the first time starts from. It
// is the latest trigger at or before now, counted as already fired, so
// registering a schedule never fires a catch-up at once. An interval's grid
// starts at the second now falls in, so a 250ms schedule fires at .000, .250,
// .500 and .750 of each second, and a 1s or longer one on whole seconds.
func baseline(s cronSchedule, now time.Time) time.Time {
	if e, ok := s.(every); ok {
		return e.latest(now.Truncate(time.Second), now)
	}
	return now.Truncate(time.Millisecond)
}

// computeFires determines which trigger times to enqueue given the last fired
// time, the current time, and the misfire policy. It returns the trigger times
// to enqueue (0, or 1) and the new lastFired to persist.
//
//   - Nothing due (next trigger after now): no fire, lastFired unchanged.
//   - Exactly one trigger due (normal tick): fire it.
//   - Multiple triggers elapsed (a gap): FireOnce fires once (for the latest).
//     Skip fires the latest only if it is less than onTimeWindow late, and
//     otherwise none. Either way lastFired fast-forwards to the latest.
//
// It never returns more than one trigger — chronos does not replay every missed
// tick (that risks a flood); MisfireRunAll is intentionally unsupported.
func computeFires(s cronSchedule, lastFired, now time.Time, policy MisfirePolicy) (fires []time.Time, newLastFired time.Time) {
	next := s.Next(lastFired)
	if next.IsZero() || next.After(now) {
		return nil, lastFired // nothing due yet, or a cron spec with no next time (Feb 30)
	}

	latest := latestTrigger(s, next, now)
	gap := latest.After(next) // more than one trigger elapsed
	switch {
	case !gap:
		return []time.Time{next}, next // normal single tick
	case policy == MisfireFireOnce:
		return []time.Time{latest}, latest // one catch-up
	case now.Sub(latest) < onTimeWindow:
		return []time.Time{latest}, latest // Skip: drop the missed, keep the current
	default: // MisfireSkip, latest is stale too
		return nil, latest // discard missed, fast-forward
	}
}

// latestTrigger returns the latest trigger at or before now, given next, a
// trigger at or before now. An interval computes it directly. A cron spec
// steps through its triggers; the scan is bounded so a very large gap (e.g. a
// schedule down for a long time) cannot block the caller's loop for an
// unbounded number of iterations; if the cap is hit, this check fast-forwards
// partway and the next one continues.
func latestTrigger(s cronSchedule, next, now time.Time) time.Time {
	if e, ok := s.(every); ok {
		return e.latest(next, now)
	}
	const maxScan = 100_000
	latest := next
	for range maxScan {
		n := s.Next(latest)
		if n.After(now) {
			break
		}
		latest = n
	}
	return latest
}

// onTimeWindow is how late a trigger may be seen and still count as on time.
// The leader checks at each trigger and at least once a second, so a trigger
// seen within a second of its time is the current one rather than a missed
// one. Without it, a check delayed a few ms past a trigger boundary saw two
// triggers elapsed and MisfireSkip dropped both, including the one due then.
const onTimeWindow = time.Second
