package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/kenshin579/chronos-go"
	"github.com/kenshin579/chronos-go/internal/testutil"
)

func TestBuildClient_ModesAndErrors(t *testing.T) {
	// 기본(둘 다 false) = standalone
	c, err := buildClient(false, false, "127.0.0.1:6379", 3)
	if err != nil {
		t.Fatalf("default: %v", err)
	}
	if _, ok := c.(*redis.Client); !ok {
		t.Errorf("default: got %T, want *redis.Client", c)
	}
	_ = c.Close()

	// 명시적 standalone
	c, err = buildClient(true, false, "127.0.0.1:6379", 0)
	if err != nil {
		t.Fatalf("standalone: %v", err)
	}
	if _, ok := c.(*redis.Client); !ok {
		t.Errorf("standalone: got %T, want *redis.Client", c)
	}
	_ = c.Close()

	// cluster: 콤마 분리 다중 주소
	c, err = buildClient(false, true, "n1:7000,n2:7001", 0)
	if err != nil {
		t.Fatalf("cluster: %v", err)
	}
	cc, ok := c.(*redis.ClusterClient)
	if !ok {
		t.Fatalf("cluster: got %T, want *redis.ClusterClient", c)
	}
	_ = cc.Close()

	// 콤마 뒤 공백/빈 조각 허용
	c, err = buildClient(false, true, " n1:7000 , n2:7001 ,", 0)
	if err != nil {
		t.Fatalf("cluster with spaces: %v", err)
	}
	_ = c.Close()
	// 빈 주소 목록은 에러
	if _, err := buildClient(false, true, " , ", 0); err == nil {
		t.Error("cluster with empty addrs: want error, got nil")
	}

	// 상호 배타
	if _, err := buildClient(true, true, "x:1", 0); err == nil {
		t.Error("standalone+cluster: want error, got nil")
	}
	// cluster + db != 0
	if _, err := buildClient(false, true, "x:1", 15); err == nil {
		t.Error("cluster with db!=0: want error, got nil")
	}
}

func TestRun_QueueLs(t *testing.T) {
	client := testutil.NewRedis(t)
	c := chronos.NewClient(client)
	defer c.Close()
	if _, err := chronos.Enqueue(context.Background(), c, greetArgs{Name: "x"}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	var out bytes.Buffer
	code := run([]string{"queue", "ls"}, chronos.NewInspector(client), &out)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0; out=%s", code, out.String())
	}
	if !strings.Contains(out.String(), "default") {
		t.Errorf("output missing queue name; got:\n%s", out.String())
	}
}

func TestRun_UnknownCommand(t *testing.T) {
	client := testutil.NewRedis(t)
	var out bytes.Buffer
	if code := run([]string{"bogus"}, chronos.NewInspector(client), &out); code == 0 {
		t.Error("unknown command should return non-zero")
	}
}

type greetArgs struct {
	Name string `json:"name"`
}

func (greetArgs) Kind() string { return "cli:greet" }

func TestRun_QueueLsIncludesCompleted(t *testing.T) {
	client := testutil.NewRedis(t)
	var out bytes.Buffer
	code := run([]string{"queue", "ls"}, chronos.NewInspector(client), &out)
	if code != 0 {
		t.Fatalf("exit = %d", code)
	}
	if !strings.Contains(out.String(), "COMPLETED") {
		t.Errorf("queue ls header missing COMPLETED:\n%s", out.String())
	}
}

func TestRun_QueuePauseResume(t *testing.T) {
	client := testutil.NewRedis(t)
	c := chronos.NewClient(client)
	defer c.Close()
	if _, err := chronos.Enqueue(context.Background(), c, greetArgs{Name: "x"}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	var out bytes.Buffer
	if code := run([]string{"queue", "pause", "default"}, chronos.NewInspector(client), &out); code != 0 {
		t.Fatalf("pause exit = %d: %s", code, out.String())
	}
	out.Reset()
	if code := run([]string{"queue", "ls"}, chronos.NewInspector(client), &out); code != 0 {
		t.Fatalf("ls exit = %d", code)
	}
	if !strings.Contains(out.String(), "PAUSED") || !strings.Contains(out.String(), "yes") {
		t.Errorf("queue ls missing paused flag:\n%s", out.String())
	}
	out.Reset()
	if code := run([]string{"queue", "resume", "default"}, chronos.NewInspector(client), &out); code != 0 {
		t.Fatalf("resume exit = %d", code)
	}
}

func TestNewNamespace(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
	defer client.Close()

	ns, err := newNamespace(client, defaultPrefix)
	if err != nil {
		t.Fatalf("default prefix: %v", err)
	}
	if ns.Prefix() != "chronos" {
		t.Errorf("default prefix = %q, want chronos", ns.Prefix())
	}
	for _, bad := range []string{"", "my{app}", "my*", "my app"} {
		if ns, err := newNamespace(client, bad); err == nil || ns != nil {
			t.Errorf("prefix %q: got (%v, %v), want an error", bad, ns, err)
		}
	}
}

// Two applications share one Redis and both have a queue named "default": each
// command must reach only the one the prefix names.
func TestRun_PrefixSelectsApplication(t *testing.T) {
	ctx := context.Background()
	client := testutil.NewRedis(t)
	ns, err := newNamespace(client, "myapp")
	if err != nil {
		t.Fatalf("namespace: %v", err)
	}
	if _, err := chronos.Enqueue(ctx, chronos.NewClient(client), greetArgs{Name: "x"}); err != nil {
		t.Fatalf("enqueue (default prefix): %v", err)
	}
	c := ns.NewClient()
	if _, err := chronos.Enqueue(ctx, c, greetArgs{Name: "x"}); err != nil {
		t.Fatalf("enqueue (myapp): %v", err)
	}
	delayed, err := chronos.Enqueue(ctx, c, greetArgs{Name: "y"},
		chronos.WithQueue("only-myapp"), chronos.WithProcessIn(time.Hour))
	if err != nil {
		t.Fatalf("enqueue delayed (myapp): %v", err)
	}
	def, app := chronos.NewInspector(client), ns.NewInspector()

	mustRun := func(insp *chronos.Inspector, args ...string) string {
		t.Helper()
		var out bytes.Buffer
		if code := run(args, insp, &out); code != 0 {
			t.Fatalf("%v: exit = %d: %s", args, code, out.String())
		}
		return out.String()
	}

	if got := mustRun(app, "queue", "ls"); !strings.Contains(got, "only-myapp") {
		t.Errorf("queue ls (myapp) misses its queue:\n%s", got)
	}
	if got := mustRun(def, "queue", "ls"); strings.Contains(got, "only-myapp") {
		t.Errorf("queue ls (default prefix) shows another application's queue:\n%s", got)
	}

	mustRun(app, "queue", "pause", "default")
	if paused, err := app.PausedQueues(ctx); err != nil || len(paused) != 1 {
		t.Errorf("myapp paused queues = %v, %v; want [default]", paused, err)
	}
	if paused, err := def.PausedQueues(ctx); err != nil || len(paused) != 0 {
		t.Errorf("default prefix paused queues = %v, %v; want none", paused, err)
	}

	mustRun(app, "task", "rm", "only-myapp", delayed.ID)
	if got := mustRun(app, "task", "ls", "only-myapp", "scheduled"); strings.Contains(got, delayed.ID) {
		t.Errorf("task rm (myapp) left the task:\n%s", got)
	}
}

// Flag parsing stops at the command, so a flag after it must fail the command
// rather than be dropped, which would act on the default prefix.
func TestRun_RejectsFlagsAfterCommand(t *testing.T) {
	client := testutil.NewRedis(t)
	insp := chronos.NewInspector(client)
	for _, args := range [][]string{
		{"queue", "ls", "--prefix", "myapp"},
		{"queue", "pause", "default", "--prefix", "myapp"},
		{"queue", "resume", "default", "--prefix=myapp"},
		{"task", "ls", "default", "archived", "--prefix=myapp"},
		{"task", "run", "default", "id", "--prefix=myapp"},
		{"task", "rm", "default", "id", "--prefix=myapp"},
	} {
		var out bytes.Buffer
		if code := run(args, insp, &out); code != 2 {
			t.Errorf("%v: exit = %d, want 2: %s", args, code, out.String())
		}
	}
	if paused, err := insp.PausedQueues(context.Background()); err != nil || len(paused) != 0 {
		t.Errorf("a rejected pause still paused %v (%v)", paused, err)
	}
}
