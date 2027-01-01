# chronos-go

[![Lint and Test](https://github.com/kenshin579/chronos-go/actions/workflows/lint-and-test.yml/badge.svg)](https://github.com/kenshin579/chronos-go/actions/workflows/lint-and-test.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/kenshin579/chronos-go.svg)](https://pkg.go.dev/github.com/kenshin579/chronos-go)
[![Docs](https://img.shields.io/badge/docs-chronos--go.advenoh.pe.kr-6366f1)](https://chronos-go.advenoh.pe.kr)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A Redis-backed **distributed task queue and scheduler** for Go, with a
type-safe generic API.

chronos-go is a modern alternative to [asynq](https://github.com/hibiken/asynq)
(now in maintenance mode). It keeps what people loved about asynq — a simple
`enqueue → handle` model, at-least-once delivery, crash recovery — and fixes its
biggest gaps: a **distributed scheduler that runs each job once across many
instances**, unbounded stream/dead-letter growth, and unique-lock expiry during
long processing.

> **v1.0.0** — the core package API is stable under semantic versioning. See
> [Stability & compatibility](#stability--compatibility).

📖 **Documentation** — guides and recipes (English & Korean) at
**[chronos-go.advenoh.pe.kr](https://chronos-go.advenoh.pe.kr)**.

## Highlights

- **Type-safe, generic API** — no `interface{}` payloads, no manual
  `json.Unmarshal`. Define a task type, register a `Handler[T]`.
- **Redis Streams + ZSETs** — immediate work rides a Streams consumer group;
  delayed/retry/archived tasks live in sorted sets. Cluster-safe (hash-tagged
  keys).
- **Reliable** — automatic retries with exponential backoff + jitter, crash
  recovery (`XAUTOCLAIM`), dead-letter with an `OnDeadLetter` hook.
- **Distributed scheduler** — interval & cron jobs, with intervals down to
  50ms. A Redis leader election ensures **only one instance enqueues** each
  trigger; a deterministic task ID fences duplicates during leader hand-off.
- **Delayed execution & de-duplication** — `WithProcessIn` / `WithProcessAt`,
  and `WithUnique` to collapse duplicate work.
- **Weighted priority queues** — queue weights are honored via smooth weighted
  round-robin (no starvation), or set `StrictPriority` to always drain
  higher-weight queues first.
- **Chains & groups** — run tasks in sequence (`NewChain`) or fan out in
  parallel and fire a callback when every member succeeds (`NewGroup`); a
  failure stops the flow, and re-running its dead-letter resumes it.
- **Heartbeat** — refreshes the lease and unique lock of in-flight tasks, so a
  long-running task is neither reclaimed nor loses its lock mid-processing.
- **Self-cleaning** — a janitor trims dead-lettered and retained-completed
  tasks by age and count, so Redis memory stays bounded.
- **Observable** — an `Inspector` API + a `chronos` CLI, a runnable tour, and a
  Prometheus + Grafana stack in `contrib/prometheus`.

## Requirements

- Go 1.26+
- Redis 6.2+ (uses `XAUTOCLAIM`)

## Install

```bash
go get github.com/kenshin579/chronos-go
```

## Quick start

Define a task, enqueue it with a client, and process it with a server.

```go
package main

import (
	"context"
	"log"

	"github.com/redis/go-redis/v9"
	"github.com/kenshin579/chronos-go"
)

// A task type: any struct with a stable Kind() (value receiver).
type EmailArgs struct {
	UserID string `json:"user_id"`
	Body   string `json:"body"`
}

func (EmailArgs) Kind() string { return "email:send" }

func main() {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
	ctx := context.Background()

	// --- worker side ---
	mux := chronos.NewMux()
	chronos.AddHandler(mux, func(ctx context.Context, t *chronos.Task[EmailArgs]) error {
		// t.Args is strongly typed — no casting, no json.Unmarshal.
		log.Printf("sending to %s: %s", t.Args.UserID, t.Args.Body)
		return nil
	})

	srv := chronos.NewServer(rdb, chronos.ServerConfig{
		Queues:      map[string]int{"default": 1},
		Concurrency: 10,
	})
	if err := srv.Start(ctx, mux); err != nil {
		log.Fatal(err)
	}
	defer srv.Shutdown(context.Background())

	// --- producer side ---
	client := chronos.NewClient(rdb)
	defer client.Close()

	if _, err := chronos.Enqueue(ctx, client, EmailArgs{UserID: "u1", Body: "hi"}); err != nil {
		log.Fatal(err)
	}

	select {} // keep the worker running
}
```

### Enqueue options

```go
chronos.Enqueue(ctx, client, EmailArgs{...},
	chronos.WithQueue("critical"),          // route to a queue
	chronos.WithMaxRetry(5),                 // retry budget (default 25)
	chronos.WithProcessIn(30*time.Minute),   // run later (delayed)
	chronos.WithUnique(10*time.Minute),      // dedup identical (kind+payload) tasks
	chronos.WithDeadLetterDiscard(),         // drop instead of archive on exhaustion
	chronos.WithRetention(24*time.Hour),     // keep the completed task for inspection
)
```

### Handler outcomes

- return `nil` → success (acked and removed — or kept for `WithRetention` for
  later inspection).
- return an `error` → retried with backoff until `MaxRetry` is exhausted, then
  dead-lettered.
- return `chronos.SkipRetry(err)` → dead-lettered immediately (permanent error).
- `panic` → recovered, treated as a retryable error.

Set an `OnDeadLetter` hook on `ServerConfig` to alert on / inspect exhausted tasks.

## Queue priority

`ServerConfig.Queues` maps queue name → weight. While every queue has work, a
queue with weight 6 is dequeued about 6× as often as a queue with weight 1
(smooth weighted round-robin — lower-weight queues never starve). When the
queue chosen for a round is empty, that round falls through to the
highest-weight queue that does have work, so an idle high-priority queue never
holds up lower ones. Weights `<= 0` are treated as `1`.

```go
srv := chronos.NewServer(rdb, chronos.ServerConfig{
	Queues: map[string]int{
		"critical": 6,
		"default":  3,
		"low":      1,
	},
	// StrictPriority: true, // always drain critical first, then default, then low
})
```

With `StrictPriority: true`, higher-weight queues are always drained first; a
lower-weight queue runs only while every higher one is empty.

An idle Server picks up a new task on any of its queues within milliseconds,
whatever the weights. It runs one watcher per queue for that, and each watcher
holds a Redis connection while the Server is idle. The watchers get a small
pool of their own, built from your client's options (`*redis.Client` or
`*redis.ClusterClient`), so they never take a connection from yours; they show
up in `CLIENT LIST` as `chronos-watch`, and hooks added to your client do not
see them. With a client type whose options cannot be copied (a `Ring`, a
custom wrapper) they share your pool: keep its `PoolSize` well above the
number of queues.

### Pausing a queue

`Inspector.PauseQueue` (or `chronos queue pause <q>`, or the web console's
⏸ toggle) stops servers from consuming a queue within about one second —
enqueueing, forwarding and recovery continue, so work simply accumulates as
pending until you resume. In-flight tasks finish normally.

## Chains

Run tasks strictly in sequence — each link is enqueued only when the previous
one succeeds:

```go
info, err := chronos.NewChain().
	Then(EncodeArgs{VideoID: "v1"}).
	Then(ThumbnailArgs{VideoID: "v1"}, chronos.WithQueue("low")).
	Then(NotifyArgs{UserID: "u1"}, chronos.WithRetention(time.Hour)).
	Enqueue(ctx, client)
```

- Per-link options: queue, retries, retention, delay (`WithProcessIn` on a link
  delays it relative to its predecessor's completion). `WithTaskID`,
  `WithUnique` and the schedule-only options are rejected inside chains.
- **Failure stops the chain.** When a link exhausts its retries and is
  dead-lettered, its successors wait inside the dead-letter (`ChainPending` in
  the Inspector shows how many). Re-run it (`chronos task run ...`) after fixing
  the cause and the chain resumes from that point.
- Handlers must stay idempotent (at-least-once). Successors are enqueued at
  most once while their record exists; a predecessor redelivered after its
  successor already finished (and was not retained) can recreate it — the
  standard at-least-once caveat. Per-link `WithRetention` closes that window
  for its duration.
- Each link carries its remaining tail in its message, so very long chains grow
  the message size — keep chains reasonably short.

## Groups

Fan out members in parallel and run a callback once **all of them succeed**:

```go
info, err := chronos.NewGroup().
	Add(ResizeArgs{File: "a.jpg"}).
	Add(ResizeArgs{File: "b.jpg"}, chronos.WithQueue("low")).
	OnComplete(ReportArgs{Batch: "b1"}, chronos.WithRetention(time.Hour)).
	Enqueue(ctx, client)
```

- Members run on any queues with per-member options; the callback fires exactly
  once while its record exists (idempotent tracking — an at-least-once
  redelivery cannot double-fire it).
- **A failed member parks the group.** Its dead-letter shows the group
  (`GroupID`, remaining members via `GroupPending` in the Inspector); re-run it
  and, once it succeeds, the callback fires if it was the last one.
- Group state lives for 7 days and every member completion renews it, so only
  a truly abandoned group (a member deleted, or dead-lettered and never re-run)
  expires — the callback then never fires. Members cannot be scheduled beyond
  that window, and `WithDeadLetterDiscard` is rejected for members (both would
  strand the group).
- Enqueueing members is not atomic: if it fails midway, already-enqueued
  members still run, but the callback can never fire early.
- A group can also sit inside a chain as a parallel stage — see
  [Parallel stages](#parallel-stages-fan-out--fan-in).

### Passing results between steps

Register a handler with `AddHandlerR` and its success return value flows
through the workflow: the next chain link reads it with
`chronos.PrevResult[R](task)`, and a group's callback receives every member's
result in Add order via `chronos.GroupResults[R](task)` (or raw bytes with
`task.RawGroupResults()`). Results are carried inside task messages — no
extra keys, no TTL to manage — and survive retries, redeliveries and
dead-letter re-runs. A result's JSON form is capped at 1 MiB
(`MaxResultSize`); larger results dead-letter the task without retry, so pass
a reference (object-store path, row ID) for big artifacts.

Each chain link receives only its *immediate* predecessor's result: an
intermediate link registered with plain `AddHandler` (no result) breaks the
relay, so the link after it gets `ErrNoResult` from `PrevResult`.

### Parallel stages (fan-out → fan-in)

`ThenGroup` puts a group in the middle (or at the end) of a chain:

```go
chronos.NewChain().
	Then(Validate{}).
	ThenGroup(chronos.NewGroup().
		Add(Encode{Res: "720p"}).
		Add(Encode{Res: "4k"}).
		OnComplete(BuildManifest{})).   // fan-in: receives GroupResults
	Then(Deploy{}).                     // receives the callback's result
	Enqueue(ctx, client)
```

Every member receives the previous stage's result (`PrevResult`), the
callback fans the member results in, and its own result flows to the next
stage. Failure semantics are unchanged: a dead-lettered member stalls the
stage until you re-run it (`RunTask`), and a completed stage is fenced
against predecessor redeliveries for as long as its callback hash lives — set
`WithRetention` on the `OnComplete` callback to keep that window closed (the
knob is the callback's retention, not the members'). A group cannot be the
first stage — start with `Then`, or use `NewGroup` directly.

### Chains as group members

A group member can be a chain (`AddChain`): each member runs its links in
sequence, and the chain's final link reports the member's completion to the
group (its last result becomes that member's `GroupResults` entry). This
expresses fan-out-of-pipelines — e.g. migrate N tenants, each a
dump→transform→load chain, in parallel, then a verify callback:

```go
g := chronos.NewGroup()
for _, t := range tenants {
	g.AddChain(chronos.NewChain().Then(Dump{t}).Then(Transform{t}).Then(Load{t}))
}
g.OnComplete(Verify{}).Enqueue(ctx, client)
```

A dead-lettered member link stalls that member until you re-run it
(`RunTask`); the chain then resumes to its final link and reports. Nesting is
one level deep: a member chain may not contain a `ThenGroup` stage, and a
group used as a `ThenGroup` stage may not have chain members.

## Scheduling (interval & cron)

Register periodic jobs on a `Scheduler`. Every instance may call `Start`; only
the elected leader enqueues, so a job fires **once** cluster-wide.

```go
sched := chronos.NewScheduler(rdb, chronos.SchedulerConfig{})

// every 30s
chronos.RegisterInterval(sched, 30*time.Second, HealthCheckArgs{})

// every 250ms (any whole number of milliseconds from 50ms)
chronos.RegisterInterval(sched, 250*time.Millisecond, PollArgs{})

// standard 5-field cron
chronos.RegisterCron(sched, "0 0 * * *", DailyReportArgs{})

sched.Start(ctx)          // safe on every instance
defer sched.Shutdown(ctx)
```

The leader wakes at each schedule's next trigger (and at least once a
second), so a trigger is enqueued within a few milliseconds of its time.
Interval triggers fall on a grid that starts at a whole second: a 250ms job
fires at .000, .250, .500 and .750 of each second, a 1s or longer one on
whole seconds.

Missed triggers (after a leader-election gap) are handled by a per-job
`WithMisfirePolicy` — `MisfireSkip` (default) or `MisfireFireOnce`.
`MisfireSkip` drops only the triggers that were really missed: if the latest
one is less than a second late it still fires. For a period of a second or
less the latest trigger is always that recent, so there the two policies
behave the same.

Registration rejects what a schedule cannot honor instead of dropping it:
an interval under 50ms or not in whole milliseconds (`100500µs`; an `@every`
cron spec follows the same rule), and `WithTaskID`, `WithUnique`, `WithProcessIn` or
`WithProcessAt` (a schedule owns its task IDs and enqueues each trigger at its
trigger time). The reverse holds too: `Enqueue`, chains and groups reject the
schedule-only `WithMisfirePolicy` and `WithSkipIfStillRunning`.

By default a job that runs longer than its period overlaps its next run. Pass
`WithSkipIfStillRunning()` to run it one at a time instead:

```go
// a 1-minute sync that sometimes takes longer than a minute
chronos.RegisterInterval(sched, time.Minute, SyncArgs{}, chronos.WithSkipIfStillRunning())
```

- A trigger is skipped while the previous run's task is unfinished: waiting
  in the queue, running, or waiting to retry. Skipped triggers are not replayed
  later. The Inspector counts them in `ScheduleInfo.Skipped`.
- A failed run retries only while the retry can start before the next
  trigger, counting the forwarder's `ForwardInterval` (1s by default);
  otherwise it is dead-lettered, so a failing job keeps to its schedule rather
  than its backoff. A sub-second job's failed run is therefore dead-lettered
  at once, and its next trigger acts as the retry.
- A task stuck unfinished holds off the job until you delete it
  (`Inspector.DeleteTask`); a growing `Skipped` count is the sign.

Registered schedules are published to a registry, so the Inspector, CLI and
web console can list them (with last-fired and liveness) even before they
first fire; entries no scheduler has refreshed for a minute show as stale. A
schedule's ID embeds its spec, so editing a cron leaves the old ID behind; a
running scheduler prunes entries it no longer registers once they go stale.
The leader records last-fired at most once a second, so for a sub-second job
it can trail the latest trigger by up to a second.

### Sub-second schedules

A sub-second job is an ordinary schedule: every trigger enqueues one task,
and `WithSkipIfStillRunning`, the misfire policy and the Inspector work as
they do for a 1-minute job.

The 50ms floor is measured. At 50ms the leader lost no trigger with ten such
jobs due at the same instant, on macOS and on Linux, while an earlier probe
lost some at 20ms and below. Under the floor, a leader that stalls for longer
than a period (the OS waking it late, a slow Redis reply) merges the triggers
in between into one. Shorter periods are rejected for that reason, not for
their cost.

Each run below drove the real scheduler for 10 minutes. The delay runs from a
trigger to its task reaching the stream (the stream entry's time):

| Run | Triggers | Missed | p50 | p99 | Max |
|---|---|---|---|---|---|
| macOS, 50ms × 1 job | 12,000 | 0 | 1ms | 3ms | 27ms |
| macOS, 50ms × 10 jobs | 120,000 | 0 | 5ms | 18ms | 49ms |
| macOS, 100ms × 1 job | 6,000 | 0 | 2ms | 4ms | 22ms |
| macOS, 100ms × 10 jobs | 60,000 | 0 | 6ms | 20ms | 50ms |
| Linux, 50ms × 1 job | 12,000 | 0 | 1ms | 7ms | 25ms |
| Linux, 50ms × 10 jobs | 120,000 | 0 | 3ms | 9ms | 35ms |
| Linux, 100ms × 1 job | 6,000 | 0 | 3ms | 5ms | 29ms |
| Linux, 100ms × 10 jobs | 60,010 | 0 | 3ms | 8ms | 30ms |

macOS is an Apple M4 Pro laptop with Redis 8.10 on the same machine; Linux is
a Docker Desktop container with Redis 7 in the same container. Both are
noisier than a dedicated server. Ten jobs due at once are enqueued one after
another, so the last of them waits for the other nine; at 50ms its worst delay
came close to a full period.

The cost grows with the trigger rate. Per job, counting the leader's enqueue
and the worker's dequeue, read, mark and ack, with the default `LeaderTTL`:

| Period | Tasks/s | Redis round trips/s | Live dedup keys | Fills `MaxCompleted` (10k) in |
|---|---|---|---|---|
| 50ms | 20 | ~100 | ~1,000 | ~8 min |
| 100ms | 10 | ~50 | ~500 | ~17 min |
| 200ms | 5 | ~25 | ~250 | ~33 min |
| 1s | 1 | ~5 | ~50 | ~2.8 h |

A 50ms job is the same load as twenty 1s jobs, small next to what one Redis
serves. What does go wrong at short periods:

- **A handler slower than the period** piles up runs. Add
  `WithSkipIfStillRunning()` so a trigger is skipped while the previous run is
  unfinished.
- **`WithRetention`** keeps up to 10,000 completed tasks per queue: a 50ms job
  fills that in minutes and pushes out every other task's history in the
  queue. The same goes for dead-lettered tasks (`MaxArchived`).
- **Many short jobs due at once** are enqueued one after another by the
  leader; if a round takes longer than the period, triggers merge.

So put a short-period job on its own queue and add `WithSkipIfStillRunning()`:

```go
chronos.RegisterInterval(sched, 100*time.Millisecond, PollArgs{},
	chronos.WithQueue("poll"), chronos.WithSkipIfStillRunning())
```

The job's queue can share a Server with other queues: an idle Server picks up
a task on any of its queues within milliseconds.

## Observability

chronos-go is a headless library, so it ships tools to *see* what it is doing:

- **Runnable tour** — every feature end-to-end, printed as it happens:
  ```bash
  go run ./examples/tour
  ```
- **CLI** — inspect and administer queues/tasks:
  ```bash
  go run ./cmd/chronos queue ls
  go run ./cmd/chronos task ls default archived
  go run ./cmd/chronos task ls default completed  # inspect retained successes
  go run ./cmd/chronos queue pause default        # stop consuming (resume to undo)
  go run ./cmd/chronos task run default <id>   # re-run a dead-letter
  go run ./cmd/chronos task rm  default <id>
  go run ./cmd/chronos --prefix myapp queue ls    # an app using NewNamespace
  ```
- **Inspector API** — the same data programmatically (`chronos.NewInspector`).
- **Prometheus + Grafana** — a `Metrics` hook (core, dependency-free) plus a
  ready stack in [`contrib/prometheus`](contrib/prometheus):
  ```bash
  cd contrib/prometheus/deploy && docker compose up --build
  # Grafana: http://localhost:3000  (dashboard "chronos-go")
  ```
- **Web console** — a browser task-management UI (card dashboard, chain/group
  visualization, bulk re-run, queue pause, schedule registry, cluster-aware)
  in [`contrib/webui`](contrib/webui):
  ```bash
  cd contrib/webui && go run ./cmd/webui                 # standalone
  go run ./cmd/webui --cluster --redis n1:7000           # Redis Cluster
  go run ./cmd/webui --prefix myapp                      # an app using NewNamespace
  ```

See [`docs/OBSERVING.md`](docs/OBSERVING.md) for Redis-level inspection.

## How it works

- **Immediate queue**: a Redis Stream per queue with one consumer group. Workers
  claim batches with `XREADGROUP`, run the handler, then `XACK` + `XDEL`. Queues
  are selected by smooth weighted round-robin (or strictly by weight with
  `StrictPriority`). When every queue is empty, one watcher per queue blocks on
  `XREAD`, which claims nothing, and wakes the fetch loop as soon as its stream
  gets a new entry; the watchers pause while the Server is busy.
- **Delayed / retry / archived**: sorted sets scored by run-at / retry-at /
  died-at; a forwarder promotes due entries back into the stream.
- **Crash recovery**: a recoverer `XAUTOCLAIM`s entries whose worker went silent
  and re-queues or dead-letters them (attempts tracked in the task hash).
- **Scheduler**: a leader (Redis `SET NX PX` lock + pub/sub resignation) runs the
  check loop, waking at each schedule's next trigger; each trigger is enqueued
  under a deterministic dedup key (`<schedule>:<trigger-unix-ms>`) so a
  split-brain hand-off cannot double-enqueue.
- **Heartbeat**: refreshes in-flight tasks' PEL idle (`XCLAIM ... JUSTID`) and
  unique-lock TTL so long-running work is safe.
- **Keys** are wrapped in a `{queue}` hash tag so every multi-key Lua script is
  Redis Cluster-safe.

## Performance

On an M4 Pro with local Redis (100-byte payloads, defaults on both sides,
median of 3), chronos-go processes **~15k tasks/s at concurrency 16** and
**~20k at 64** end to end — about **2.5–4x asynq** at those settings, with
enqueue throughput on par (~26k/s vs ~27k/s). Fetches are batched
(`XREADGROUP COUNT` + pipelining), so throughput scales with worker
concurrency; at low concurrency (C=1) asynq is ~1.5x faster. Full methodology,
tables, and caveats: [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md) — reproduce
with `make bench`.

## Redis Cluster

chronos-go works on Redis Cluster out of the box. Every key of a queue is
wrapped in a `{queue}` hash tag, so a queue's keys share one slot (multi-key
Lua stays atomic) while different queues spread across the cluster.

```go
rdb := redis.NewClusterClient(&redis.ClusterOptions{
	Addrs: []string{"node1:6379", "node2:6379", "node3:6379"},
})
srv := chronos.NewServer(rdb, chronos.ServerConfig{ /* ... */ })
```

The CLI connects with `--cluster` (seed nodes, comma-separated — one is enough):

```bash
chronos --cluster --redis node1:6379,node2:6379 queue ls
```

Notes:
- Redis Cluster has only logical database 0 (`--db` is standalone-only).
- The global keys (`chronos:queues`, the scheduler leader lock) are accessed
  with single-key commands or single-key Lua scripts only, so they are
  cluster-safe without a hash tag.
- Sentinel: inject a `redis.NewFailoverClient` — it satisfies the same
  `redis.UniversalClient` interface — but Sentinel is not part of our tested
  matrix yet.

### Verifying against a real cluster

The repo ships a disposable 6-node cluster and a script-complete integration
suite (every Lua script and command pattern runs on cluster at least once):

```bash
cd deploy/redis-cluster && docker compose up -d --wait && cd ../..
make test-cluster
```

CI runs the same suite on every pull request.

## Sharing a Redis database

By default every key is prefixed `chronos:`. Two chronos-go deployments on the
same Redis database therefore collide — most damagingly on `chronos:leader`, the
single lock that decides which process fires schedules. The loser stops firing
and nothing is logged. Give each deployment its own namespace:

```go
ns := chronos.NewNamespace(rdb, "inspireme")

client := ns.NewClient()
srv := ns.NewServer(chronos.ServerConfig{Queues: map[string]int{"default": 1}})
sched := ns.NewScheduler(chronos.SchedulerConfig{})
insp := ns.NewInspector()
```

Derive all four from one `Namespace`. Setting a prefix on some and not others
produces tasks that are enqueued but never processed, with no error anywhere.

The prefix must not contain braces (they break the Redis Cluster hash tag),
glob metacharacters, or whitespace; `NewNamespace` panics on those. A prefix
works identically on standalone and Cluster, which a separate logical database
does not — Cluster has only DB 0.

The package-level `NewClient` / `NewServer` / `NewScheduler` / `NewInspector`
are equivalent to the default `chronos` prefix, so existing deployments are
unaffected and need no migration.

The CLI and the web console show one application at a time: the default prefix,
or the one you name with `--prefix`. Put the flag before the command.

```bash
chronos --prefix inspireme queue ls
```

**Changing the prefix of a running deployment requires draining in-flight tasks
first.** A task's unique-lock key is stored in its body, so a task enqueued
under one prefix cannot have its lock released under another.

## Delivery semantics

chronos-go is **at-least-once**: a task can run more than once (e.g. a worker
crashes after finishing but before acking). **Make handlers idempotent.**

## vs. asynq

| | asynq | chronos-go |
|---|---|---|
| Payload API | `[]byte` + manual unmarshal | generic `Task[T]` (type-safe) |
| Scheduler across instances | app must ensure a single scheduler | built-in leader election + deterministic dedup |
| Unique lock during long processing | can expire (TTL only) | heartbeat renews it |
| Stream / dead-letter growth | — | trimmed (`XDEL`) + janitor retention |
| Backend | Redis | Redis |

## Stability & compatibility

From **v1.0.0**, the core package (`github.com/kenshin579/chronos-go`) follows
[semantic versioning](https://semver.org): breaking changes to its public API
land only in a new major version. APIs slated for removal are marked with a
`// Deprecated:` godoc comment for at least one minor release first.

Not covered by this guarantee: the `contrib/` modules (`contrib/webui`,
`contrib/prometheus`) — experimental, versioned separately — and any `internal/`
package. The core `Metrics` hook (zero dependencies) is part of the core API.

Supported Go versions: the two most recent stable releases.

## Known limitations / roadmap

Delivery is **at-least-once** — a handler may run more than once (crash
redelivery, or a recoverer reclaiming a task idle longer than `RecoverMinIdle`),
so handlers must be idempotent.

- **Scheduler fencing** relies on a dedup TTL (`10 × LeaderTTL`), not a fencing
  token. A leader renews its lease before firing if the lease may have run
  out, so a pause between checks is safe, but a pause longer than that window
  in the middle of a check could double-fire a trigger. Instances must share
  one clock and `Location`.
- **Unique locks** cover in-flight tasks via heartbeat; a task waiting in the
  retry/scheduled set is covered only by its lock TTL, so set the TTL to exceed
  the task's total lifetime.
- **Queue pause** takes effect within ~1s (server-side cache). `PauseQueue`
  accepts any queue name; an unknown name lingers in the paused set until
  `ResumeQueue` clears it (no effect on active queues).
- **Workflow nesting is one level**: a group member may be a chain (`AddChain`),
  and a chain may contain a parallel stage (`ThenGroup`), but not deeper (a
  member chain cannot contain a `ThenGroup`, and a group cannot nest a group).
- **Results** are capped at 1 MiB (`MaxResultSize`); pass a reference for larger
  artifacts. Results are relay-only (no out-of-workflow result store).

Roadmap (not yet built): asynq→chronos migration guide, official Sentinel
support, deeper workflow nesting.

## Development

Tests run against a real Redis (skipped if none is reachable at `$REDIS_ADDR`,
default `127.0.0.1:6379`). They share a logical DB, so run packages serially:

```bash
make check        # gofmt + vet + go test ./... -race -p 1 + contrib tests
```

CI runs the Redis Cluster integration tests on every pull request. Locally they
are optional and skipped by default: start the cluster in
[`deploy/redis-cluster`](deploy/redis-cluster) and run `make test-cluster`.

Before major releases, run `make soak` — an hour-long leak soak against a
local Redis (heap / goroutine / keyspace trend check; `-duration 4h` for
v1.0.0-grade ones). See [`benchmarks/README.md`](benchmarks/README.md).

## License

[MIT](LICENSE)
