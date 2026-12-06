package chronos

import "time"

// MisfirePolicy decides what happens when a schedule's triggers were missed
// (e.g. during a leader-election gap or downtime).
type MisfirePolicy int

const (
	// MisfireSkip (default) discards missed triggers and resumes on schedule.
	// When several triggers elapsed at once, the latest still fires if it is
	// less than a second late: it is the current trigger, seen on time, and
	// only the ones before it were missed.
	MisfireSkip MisfirePolicy = iota
	// MisfireFireOnce fires exactly one catch-up trigger if any were missed.
	MisfireFireOnce
)

// cronSchedule is the minimal schedule interface computeFires needs. It matches
// robfig/cron's Schedule (Next returns the first activation time after t).
type cronSchedule interface {
	Next(time.Time) time.Time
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
	if next.After(now) {
		return nil, lastFired // nothing due yet
	}

	// Find the latest trigger that is <= now. The scan is bounded so a very large
	// gap (e.g. a schedule down for a long time) cannot block the caller's loop
	// for an unbounded number of iterations; if the cap is hit, this tick
	// fast-forwards partway and the next tick continues.
	const maxScan = 100_000
	latest := next
	for i := 0; i < maxScan; i++ {
		n := s.Next(latest)
		if n.After(now) {
			break
		}
		latest = n
	}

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

// onTimeWindow is how late a trigger may be seen and still count as on time.
// The leader looks once a second, so a trigger seen within a second of its
// time is the current one rather than a missed one. Without it, a tick delayed
// a few ms past a second boundary saw two triggers elapsed and MisfireSkip
// dropped both, including the one that was due right then.
const onTimeWindow = time.Second
