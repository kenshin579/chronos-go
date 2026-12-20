# Contributing

Thanks for helping improve chronos-go.

## Prerequisites

- Go (the two most recent stable releases)
- A local Redis for tests: `redis-server --port 6379` (or Docker)

## Running tests

```bash
make check          # fmt-check + vet + race tests + contrib + benchmarks build
go test ./... -p 1  # -p 1 is required: packages share Redis DB 15 and flush it,
                    # so parallel package execution clobbers state
```

## Redis Cluster (optional locally)

CI runs the cluster-safety tests on every pull request. To run them yourself,
start the disposable local cluster first:

```bash
cd deploy/redis-cluster && docker compose up -d --wait   # 6-node cluster
make test-cluster   # other targets skip these tests unless REDIS_CLUSTER_ADDRS is set
```

## Soak test (optional)

Long-running leak check (heap / goroutine / Redis keyspace trend):

```bash
make soak                                    # 1 hour
cd benchmarks && go run ./cmd/soak -duration 4h   # before a major release
```

## Pull requests

- Branch from `main`; never commit to `main` directly.
- Keep the public API stable (see the Stability section in the README). Breaking
  changes to the core package require a major version and prior discussion.
- Include tests; `make check` must be green.
