package chronos

import (
	"testing"
	"time"
)

// everySecond is a trivial schedule: next trigger is the next whole second after t.
type everySecond struct{}

func (everySecond) Next(t time.Time) time.Time {
	return t.Truncate(time.Second).Add(time.Second)
}

func TestComputeFires_NormalTick_FiresOnce(t *testing.T) {
	sched := everySecond{}
	last := time.Unix(100, 0)
	now := time.Unix(101, 0) // exactly one trigger (101) is due
	fires, newLast := computeFires(sched, last, now, MisfireSkip)
	if len(fires) != 1 || !fires[0].Equal(time.Unix(101, 0)) {
		t.Fatalf("fires = %v, want [101]", fires)
	}
	if !newLast.Equal(time.Unix(101, 0)) {
		t.Errorf("newLast = %v, want 101", newLast)
	}
}

func TestComputeFires_NotDue_NoFire(t *testing.T) {
	fires, newLast := computeFires(everySecond{}, time.Unix(101, 0), time.Unix(101, 0), MisfireSkip)
	if len(fires) != 0 {
		t.Errorf("fires = %v, want none", fires)
	}
	if !newLast.Equal(time.Unix(101, 0)) {
		t.Errorf("newLast = %v, want unchanged 101", newLast)
	}
}

// every is a schedule whose triggers fall on multiples of d.
type every time.Duration

func (e every) Next(t time.Time) time.Time {
	d := time.Duration(e)
	return t.Truncate(d).Add(d)
}

func TestComputeFires_Gap_Skip_FiresLatestWhenOnTime(t *testing.T) {
	// last=100, now=105 → 101..105 elapsed. 101..104 are missed and dropped, but
	// 105 is due right now, so it is on time and fires.
	fires, newLast := computeFires(everySecond{}, time.Unix(100, 0), time.Unix(105, 0), MisfireSkip)
	if len(fires) != 1 || !fires[0].Equal(time.Unix(105, 0)) {
		t.Errorf("fires = %v, want [105] (the latest trigger is on time)", fires)
	}
	if !newLast.Equal(time.Unix(105, 0)) {
		t.Errorf("newLast = %v, want 105", newLast)
	}
}

func TestComputeFires_Gap_Skip_FiresNoneWhenLatestIsLate(t *testing.T) {
	// A 10s schedule down from 100 to 121: 110 and 120 elapsed, and the latest
	// (120) is already a full second late, so Skip drops it too.
	fires, newLast := computeFires(every(10*time.Second), time.Unix(100, 0), time.Unix(121, 0), MisfireSkip)
	if len(fires) != 0 {
		t.Errorf("fires = %v, want none (latest trigger is 1s late)", fires)
	}
	if !newLast.Equal(time.Unix(120, 0)) {
		t.Errorf("newLast = %v, want 120 (fast-forwarded)", newLast)
	}
	// Just under a second late still counts as on time.
	fires, _ = computeFires(every(10*time.Second), time.Unix(100, 0), time.Unix(120, 999_000_000), MisfireSkip)
	if len(fires) != 1 || !fires[0].Equal(time.Unix(120, 0)) {
		t.Errorf("fires at 120.999 = %v, want [120]", fires)
	}
}

// S2 in docs/research/2026-11-05-scheduler-known-issues.md: a tick sitting
// just before the second, delivered 2ms late, crosses two boundaries at once.
// Skip used to drop both triggers; now only the one in between is missed.
func TestComputeFires_TickDelayedPastTwoBoundaries(t *testing.T) {
	at := func(ms int64) time.Time { return time.UnixMilli(ms) }
	last := time.Unix(99, 0)
	ticks := []struct {
		now  time.Time
		want []time.Time
	}{
		{at(100_999), []time.Time{time.Unix(100, 0)}},
		{at(102_001), []time.Time{time.Unix(102, 0)}}, // 101 missed, 102 on time
		{at(102_999), nil},
		{at(103_999), []time.Time{time.Unix(103, 0)}},
	}
	for _, tk := range ticks {
		fires, newLast := computeFires(everySecond{}, last, tk.now, MisfireSkip)
		if len(fires) != len(tk.want) || (len(fires) == 1 && !fires[0].Equal(tk.want[0])) {
			t.Errorf("tick at %v: fires = %v, want %v", tk.now.UnixMilli(), fires, tk.want)
		}
		last = newLast
	}
}

func TestComputeFires_Gap_FireOnce_FiresLatestOnce(t *testing.T) {
	// Same gap; FireOnce catches up with exactly one fire (for the latest trigger).
	fires, newLast := computeFires(everySecond{}, time.Unix(100, 0), time.Unix(105, 0), MisfireFireOnce)
	if len(fires) != 1 || !fires[0].Equal(time.Unix(105, 0)) {
		t.Fatalf("FireOnce fires = %v, want [105]", fires)
	}
	if !newLast.Equal(time.Unix(105, 0)) {
		t.Errorf("newLast = %v, want 105", newLast)
	}
}
