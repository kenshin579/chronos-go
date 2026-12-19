package rdb

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// watchReadCount caps how many entries one WaitStream call reads. Only the
// newest ID is used, but a watcher that resumes from an old ID first sees the
// entries still in the stream (tasks in flight), so the cap bounds both the
// reply size and how many reads it takes to catch up.
const watchReadCount = 128

// LastStreamID returns the ID of the newest entry in the queue's stream, or
// "0-0" if the stream is empty. A watcher starts from it so it reports only
// entries added afterwards.
func (r *RDB) LastStreamID(ctx context.Context, qname string) (string, error) {
	res, err := r.client.XRevRangeN(ctx, r.keys.StreamKey(qname), "+", "-", 1).Result()
	if err != nil {
		return "", err
	}
	if len(res) == 0 {
		return "0-0", nil
	}
	return res[0].ID, nil
}

// WaitStream blocks up to block until the queue's stream has an entry newer
// than after, and returns the newest such ID. It reads with XREAD, outside the
// consumer group, so it claims nothing: it only tells the caller that there
// may be work. Returns ErrNoTask if nothing arrived within block. block must
// be positive (BLOCK 0 would wait forever).
//
// It touches a single key, so it is Redis Cluster-safe.
func (r *RDB) WaitStream(ctx context.Context, qname, after string, block time.Duration) (string, error) {
	res, err := r.client.XRead(ctx, &redis.XReadArgs{
		Streams: []string{r.keys.StreamKey(qname), after},
		Count:   watchReadCount,
		Block:   block,
	}).Result()
	if err == redis.Nil {
		return "", ErrNoTask
	}
	if err != nil {
		return "", err
	}
	if len(res) == 0 || len(res[0].Messages) == 0 {
		return "", ErrNoTask
	}
	msgs := res[0].Messages
	return msgs[len(msgs)-1].ID, nil
}
