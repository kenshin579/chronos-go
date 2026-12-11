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
	fires, newLast := computeFires(every{10 * time.Second}, time.Unix(100, 0), time.Unix(121, 0), MisfireSkip)
	if len(fires) != 0 {
		t.Errorf("fires = %v, want none (latest trigger is 1s late)", fires)
	}
	if !newLast.Equal(time.Unix(120, 0)) {
		t.Errorf("newLast = %v, want 120 (fast-forwarded)", newLast)
	}
	// Just under a second late still counts as on time.
	fires, _ = computeFires(every{10 * time.Second}, time.Unix(100, 0), time.Unix(120, 999_000_000), MisfireSkip)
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

// ms is a test helper: S + n milliseconds, for a whole second S.
func ms(n int64) time.Time { return time.UnixMilli(1_700_000_000_000 + n) }

func TestEvery_Latest(t *testing.T) {
	e := every{250 * time.Millisecond}
	for _, tc := range []struct{ now, want int64 }{
		{0, 0},
		{249, 0},
		{250, 250},
		{999, 750},
		{86_400_100, 86_400_000}, // a day later, in one step
		{-5, 0},                  // a clock stepped back: stay put
	} {
		if got := e.latest(ms(0), ms(tc.now)); !got.Equal(ms(tc.want)) {
			t.Errorf("latest(S, S+%dms) = S+%dms, want S+%dms", tc.now, got.Sub(ms(0)).Milliseconds(), tc.want)
		}
	}
}

// A schedule seen for the first time treats the latest trigger at or before
// now as fired, so nothing fires at once and the next trigger is on its grid.
func TestBaseline(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sched cronSchedule
		now   int64
		want  int64
	}{
		{"250ms starts on the quarter second", every{250 * time.Millisecond}, 700, 500},
		{"1500ms starts on the second", every{1500 * time.Millisecond}, 700, 0},
		{"1h starts on the second", every{time.Hour}, 999, 0},
		{"cron starts at now", everySecond{}, 700, 700},
	} {
		got := baseline(tc.sched, ms(tc.now))
		if !got.Equal(ms(tc.want)) {
			t.Errorf("%s: baseline(S+%dms) = S+%dms, want S+%dms", tc.name, tc.now, got.Sub(ms(0)).Milliseconds(), tc.want)
		}
		if fires, _ := computeFires(tc.sched, got, ms(tc.now), MisfireSkip); len(fires) != 0 {
			t.Errorf("%s: fires %v at once, want none", tc.name, fires)
		}
	}
}

// A sub-second schedule checked at each trigger fires every one of them, and
// a period that is not a whole second keeps its own grid.
func TestComputeFires_SubSecondPeriods(t *testing.T) {
	for _, period := range []int64{50, 250, 1500} {
		e := every{time.Duration(period) * time.Millisecond}
		last := ms(0)
		for i := int64(1); i <= 8; i++ {
			now := ms(i*period + 3) // checked 3ms after each trigger
			fires, newLast := computeFires(e, last, now, MisfireSkip)
			if len(fires) != 1 || !fires[0].Equal(ms(i*period)) {
				t.Fatalf("%dms, check %d: fires = %v, want [S+%dms]", period, i, fires, i*period)
			}
			last = newLast
		}
	}
}

// For a period of a second or less the latest trigger is always less than a
// period late, so after a gap MisfireSkip fires it just like MisfireFireOnce.
func TestComputeFires_SubSecondGap_SkipEqualsFireOnce(t *testing.T) {
	e := every{100 * time.Millisecond}
	now := ms(86_400_050) // down for a day
	for _, policy := range []MisfirePolicy{MisfireSkip, MisfireFireOnce} {
		fires, newLast := computeFires(e, ms(0), now, policy)
		if len(fires) != 1 || !fires[0].Equal(ms(86_400_000)) || !newLast.Equal(ms(86_400_000)) {
			t.Errorf("policy %d: fires = %v newLast = %v, want the trigger at S+1d", policy, fires, newLast)
		}
	}
}

// never is a cron spec with no next time; robfig/cron returns the zero time
// for one such as "0 0 30 2 *".
type never struct{}

func (never) Next(time.Time) time.Time { return time.Time{} }

// A spec that never fires fires nothing, rather than a trigger in year 1.
func TestComputeFires_NeverFiringSpec(t *testing.T) {
	fires, newLast := computeFires(never{}, ms(0), ms(5000), MisfireFireOnce)
	if len(fires) != 0 || !newLast.Equal(ms(0)) {
		t.Errorf("fires = %v newLast = %v, want none and unchanged", fires, newLast)
	}
}
