# Local Redis Cluster (integration testing)

A disposable 6-node Redis Cluster (3 masters + 3 replicas, ports 7000-7005)
for chronos-go's cluster integration tests. CI starts it on every pull request;
locally it is optional. Data is NOT persisted — a `down` + `up` starts a fresh
cluster (a plain restart preserves the container layer and re-joins the existing
cluster).

## Up / down

```bash
docker compose up -d --wait   # returns once the cluster is ready
docker compose down
```

## Run the tests against it

```bash
# from the repo root
make test-cluster
```

## Poke at it manually

```bash
redis-cli -c -p 7000 cluster info      # cluster_state:ok
go run ./cmd/chronos --cluster --redis 127.0.0.1:7000 queue ls
```
