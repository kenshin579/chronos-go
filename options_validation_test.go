package chronos

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/kenshin579/chronos-go/internal/base"
	"github.com/kenshin579/chronos-go/internal/testutil"
)

// Options a schedule cannot honor are rejected at registration, the way a
// chain rejects the ones it cannot honor, rather than silently dropped.
func TestRegister_RejectsOptionsAScheduleCannotHonor(t *testing.T) {
	client := testutil.NewRedis(t)
	cases := []struct {
		name string
		opt  Option
	}{
		{"WithTaskID", WithTaskID("daily-report")},
		{"WithUnique", WithUnique(time.Minute)},
		{"WithProcessIn", WithProcessIn(10 * time.Minute)},
		{"WithProcessAt", WithProcessAt(time.Now().Add(time.Hour))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := NewScheduler(client, SchedulerConfig{})
			register := map[string]func() error{
				"interval": func() error { return RegisterInterval(s, time.Minute, tickArgs{}, tc.opt) },
				"cron":     func() error { return RegisterCron(s, "0 3 * * *", tickArgs{}, tc.opt) },
			}
			for how, reg := range register {
				err := reg()
				if err == nil || !strings.Contains(err.Error(), tc.name) {
					t.Errorf("%s: err = %v, want an error naming %s", how, err, tc.name)
				}
			}
			if len(s.entries) != 0 {
				t.Errorf("a rejected registration must not be kept: %d entries", len(s.entries))
			}
		})
	}
}

// WithUnique's rejection points at the option that does what it was meant to.
func TestRegister_WithUniquePointsToSkipIfStillRunning(t *testing.T) {
	s := NewScheduler(testutil.NewRedis(t), SchedulerConfig{})
	err := RegisterInterval(s, time.Minute, tickArgs{}, WithUnique(time.Minute))
	if err == nil || !strings.Contains(err.Error(), "WithSkipIfStillRunning") {
		t.Errorf("err = %v, want it to suggest WithSkipIfStillRunning", err)
	}
}

// Every unsupported option is reported at once, not one per attempt.
func TestRegister_ReportsEveryUnsupportedOption(t *testing.T) {
	s := NewScheduler(testutil.NewRedis(t), SchedulerConfig{})
	err := RegisterInterval(s, time.Minute, tickArgs{}, WithTaskID("x"), WithUnique(time.Minute))
	if err == nil || !strings.Contains(err.Error(), "WithTaskID") || !strings.Contains(err.Error(), "WithUnique") {
		t.Errorf("err = %v, want both WithTaskID and WithUnique named", err)
	}
}

func TestRegister_AcceptsScheduleOptions(t *testing.T) {
	s := NewScheduler(testutil.NewRedis(t), SchedulerConfig{})
	opts := []Option{
		WithQueue("reports"), WithMaxRetry(3), WithDeadLetterDiscard(), WithRetention(time.Hour),
		WithMisfirePolicy(MisfireFireOnce), WithSkipIfStillRunning(),
	}
	if err := RegisterInterval(s, time.Minute, tickArgs{}, opts...); err != nil {
		t.Errorf("interval: %v", err)
	}
	if err := RegisterCron(s, "0 3 * * *", tickArgs{}, opts...); err != nil {
		t.Errorf("cron: %v", err)
	}
}

// Trigger IDs are unix milliseconds, so an interval must be whole
// milliseconds and at least minInterval; it is never truncated or rounded.
func TestRegisterInterval_RequiresWholeMilliseconds(t *testing.T) {
	s := NewScheduler(testutil.NewRedis(t), SchedulerConfig{})
	for _, d := range []time.Duration{0, -time.Second, minInterval - time.Millisecond, 100*time.Millisecond + 500*time.Microsecond, 90*time.Second + 500*time.Microsecond} {
		if err := RegisterInterval(s, d, tickArgs{}); err == nil {
			t.Errorf("RegisterInterval(%v): want an error", d)
		}
	}
	for _, d := range []time.Duration{minInterval, 250 * time.Millisecond, 1100 * time.Millisecond, 1500 * time.Millisecond, time.Second, 90*time.Second + time.Millisecond} {
		if err := RegisterInterval(s, d, tickArgs{}); err != nil {
			t.Errorf("RegisterInterval(%v): %v", d, err)
		}
	}
}

// An @every spec in RegisterCron follows RegisterInterval's rules; cron's own
// @every would have rounded a sub-second period up to 1s.
func TestRegisterCron_EveryFollowsIntervalRules(t *testing.T) {
	s := NewScheduler(testutil.NewRedis(t), SchedulerConfig{})
	for _, spec := range []string{"@every 10ms", "@every 100500us", "CRON_TZ=UTC @every 49ms"} {
		if err := RegisterCron(s, spec, tickArgs{}); err == nil {
			t.Errorf("RegisterCron(%q): want an error", spec)
		}
	}
	for _, spec := range []string{"@every 500ms", "@every 1500ms", "@every 1.5s", "CRON_TZ=UTC @every 250ms", "@every 1s", "@every 2m", "0 3 * * *", "@hourly"} {
		if err := RegisterCron(s, spec, tickArgs{}); err != nil {
			t.Errorf("RegisterCron(%q): %v", spec, err)
		}
	}
}

// Schedule-only options are rejected by a plain Enqueue, a chain and a group,
// before anything is written.
func TestScheduleOnlyOptions_RejectedOutsideSchedules(t *testing.T) {
	client := testutil.NewRedis(t)
	ctx := context.Background()
	c := NewClient(client)
	defer c.Close()

	cases := []struct {
		name string
		opt  Option
	}{
		{"WithMisfirePolicy", WithMisfirePolicy(MisfireSkip)}, // the default value still counts as given
		{"WithMisfirePolicy", WithMisfirePolicy(MisfireFireOnce)},
		{"WithSkipIfStillRunning", WithSkipIfStillRunning()},
	}
	for _, tc := range cases {
		paths := map[string]func() error{
			"Enqueue": func() error { _, err := Enqueue(ctx, c, emailArgs{UserID: "u"}, tc.opt); return err },
			"chain first link": func() error {
				_, err := NewChain().Then(emailArgs{UserID: "a"}, tc.opt).Then(emailArgs{UserID: "b"}).Enqueue(ctx, c)
				return err
			},
			"chain later link": func() error {
				_, err := NewChain().Then(emailArgs{UserID: "a"}).Then(emailArgs{UserID: "b"}, tc.opt).Enqueue(ctx, c)
				return err
			},
			"group member": func() error {
				_, err := NewGroup().Add(emailArgs{UserID: "m"}, tc.opt).OnComplete(emailArgs{UserID: "cb"}).Enqueue(ctx, c)
				return err
			},
			"group callback": func() error {
				_, err := NewGroup().Add(emailArgs{UserID: "m"}).OnComplete(emailArgs{UserID: "cb"}, tc.opt).Enqueue(ctx, c)
				return err
			},
		}
		for path, run := range paths {
			if err := run(); err == nil || !strings.Contains(err.Error(), tc.name) {
				t.Errorf("%s with %s: err = %v, want an error naming it", path, tc.name, err)
			}
		}
	}
	if n, _ := client.XLen(ctx, base.StreamKey(DefaultQueue)).Result(); n != 0 {
		t.Errorf("stream len = %d, want 0 (rejected calls must not enqueue)", n)
	}
}
