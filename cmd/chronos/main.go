// Command chronos is a CLI for inspecting and administering chronos-go queues.
//
//	chronos [--redis addr] [--db n] queue ls                       # standalone (default)
//	chronos --cluster --redis n1:7000,n2:7001 queue ls             # Redis Cluster
//	chronos --prefix myapp queue ls                                # an app using NewNamespace(rdb, "myapp")
//	chronos [flags] queue pause  <queue>                            # stop consumption (~1s); unknown names are accepted and stay paused until resume
//	chronos [flags] queue resume <queue>
//	chronos [flags] task ls   <queue> <scheduled|retry|archived|completed>
//	chronos [flags] task run  <queue> <task-id>
//	chronos [flags] task rm   <queue> <task-id>
//
// Flags go before the command.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"

	"github.com/redis/go-redis/v9"

	"github.com/kenshin579/chronos-go"
)

// defaultPrefix is the key prefix of an application that uses no namespace.
const defaultPrefix = "chronos"

func main() {
	standalone := flag.Bool("standalone", false, "connect to a standalone Redis (default)")
	cluster := flag.Bool("cluster", false, "connect to a Redis Cluster (--redis takes comma-separated seed nodes)")
	addr := flag.String("redis", envOr("REDIS_ADDR", "127.0.0.1:6379"), "Redis address (comma-separated for --cluster)")
	db := flag.Int("db", 0, "Redis database number (standalone only; cluster has only DB 0)")
	prefix := flag.String("prefix", defaultPrefix, "key prefix of the application (the one it passes to NewNamespace)")
	flag.Parse()

	client, err := buildClient(*standalone, *cluster, *addr, *db)
	if err != nil {
		fmt.Fprintln(os.Stderr, "chronos:", err)
		os.Exit(2)
	}

	ns, err := newNamespace(client, *prefix)
	if err != nil {
		fmt.Fprintln(os.Stderr, "chronos: invalid --prefix:", err)
		os.Exit(2)
	}

	// Not deferred: os.Exit skips deferred calls, so close explicitly first.
	code := run(flag.Args(), ns.NewInspector(), os.Stdout)
	_ = client.Close()
	os.Exit(code)
}

// buildClient creates the Redis client for the chosen mode. The default (no
// mode flag) is standalone, matching the CLI's historical behavior.
func buildClient(standalone, cluster bool, addr string, db int) (redis.UniversalClient, error) {
	if standalone && cluster {
		return nil, errors.New("--standalone and --cluster are mutually exclusive")
	}
	if cluster {
		if db != 0 {
			return nil, errors.New("--db is not supported with --cluster: Redis Cluster has only database 0")
		}
		addrs := splitAddrs(addr)
		if len(addrs) == 0 {
			return nil, errors.New("--cluster requires at least one seed address in --redis")
		}
		return redis.NewClusterClient(&redis.ClusterOptions{Addrs: addrs}), nil
	}
	return redis.NewClient(&redis.Options{Addr: addr, DB: db}), nil
}

// newNamespace returns the namespace of the application to inspect. An invalid
// prefix is a typo on the command line, so the panic NewNamespace raises for it
// becomes an error.
func newNamespace(client redis.UniversalClient, prefix string) (ns *chronos.Namespace, err error) {
	defer func() {
		if r := recover(); r != nil {
			ns, err = nil, errors.New(strings.TrimPrefix(fmt.Sprint(r), "chronos: "))
		}
	}()
	return chronos.NewNamespace(client, prefix), nil
}

// splitAddrs splits a comma-separated address list, trimming whitespace and
// dropping empty entries.
func splitAddrs(s string) []string {
	parts := strings.Split(s, ",")
	addrs := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			addrs = append(addrs, p)
		}
	}
	return addrs
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// run executes a CLI command through the given Inspector, writing to out. It
// returns a process exit code. Split out from main for testability.
//
// Every command takes an exact number of arguments. Flag parsing stops at the
// command, so a flag written after it lands here: ignoring it would run the
// command on the wrong application (queue pause q --prefix myapp).
func run(args []string, insp *chronos.Inspector, out io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(out, "usage: chronos <queue|task> ...")
		return 2
	}
	ctx := context.Background()

	switch args[0] {
	case "queue":
		if len(args) >= 2 {
			switch args[1] {
			case "ls":
				if len(args) == 2 {
					return queueLs(ctx, insp, out)
				}
			case "pause", "resume":
				if len(args) != 3 {
					fmt.Fprintf(out, "usage: chronos [flags] queue %s <queue>\n", args[1])
					return 2
				}
				var err error
				if args[1] == "pause" {
					err = insp.PauseQueue(ctx, args[2])
				} else {
					err = insp.ResumeQueue(ctx, args[2])
				}
				if err != nil {
					fmt.Fprintf(out, "error: %v\n", err)
					return 1
				}
				fmt.Fprintf(out, "%sd %s\n", args[1], args[2])
				return 0
			}
		}
	case "task":
		if len(args) >= 2 {
			switch args[1] {
			case "ls":
				if len(args) == 4 {
					return taskLs(ctx, insp, out, args[2], args[3])
				}
			case "run":
				if len(args) == 4 {
					return taskAction(ctx, out, "run", func() error { return insp.RunTask(ctx, args[2], args[3]) })
				}
			case "rm":
				if len(args) == 4 {
					return taskAction(ctx, out, "rm", func() error { return insp.DeleteTask(ctx, args[2], args[3]) })
				}
			}
		}
	}
	fmt.Fprintf(out, "unknown or malformed command (flags go before the command): %v\n", args)
	return 2
}

func queueLs(ctx context.Context, insp *chronos.Inspector, out io.Writer) int {
	queues, err := insp.Queues(ctx)
	if err != nil {
		fmt.Fprintf(out, "error: %v\n", err)
		return 1
	}
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "QUEUE\tPENDING\tACTIVE\tSCHEDULED\tRETRY\tARCHIVED\tCOMPLETED\tPAUSED")
	for _, q := range queues {
		paused := "-"
		if q.Paused {
			paused = "yes"
		}
		fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%d\t%d\t%d\t%s\n", q.Queue, q.Pending, q.Active, q.Scheduled, q.Retry, q.Archived, q.Completed, paused)
	}
	tw.Flush()
	return 0
}

func taskLs(ctx context.Context, insp *chronos.Inspector, out io.Writer, queue, state string) int {
	tasks, err := insp.ListTasks(ctx, queue, state, 100)
	if err != nil {
		fmt.Fprintf(out, "error: %v\n", err)
		return 1
	}
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tKIND\tQUEUE")
	for _, t := range tasks {
		fmt.Fprintf(tw, "%s\t%s\t%s\n", t.ID, t.Kind, t.Queue)
	}
	tw.Flush()
	return 0
}

func taskAction(ctx context.Context, out io.Writer, verb string, fn func() error) int {
	if err := fn(); err != nil {
		fmt.Fprintf(out, "error: %v\n", err)
		return 1
	}
	fmt.Fprintf(out, "%s: ok\n", verb)
	return 0
}
