package chronos

import (
	"context"
	"sync"
	"time"

	"github.com/kenshin579/chronos-go/internal/rdb"
)

// A Server runs one watcher per queue so an idle fetch loop learns of new work
// on any queue within milliseconds. Without them it could block on only one
// queue at a time, and a task enqueued into another queue waited up to a
// second. The watchers only report; the fetch loop is still the one place that
// claims tasks, so weights, StrictPriority, batching and the heartbeat are
// unaffected.

// idleGate lets the queue watchers run only while the fetch loop is idle, so
// a busy Server spends no Redis commands on them.
type idleGate struct {
	mu sync.Mutex
	ch chan struct{} // closed while the gate is open
}

func newIdleGate() *idleGate {
	return &idleGate{ch: make(chan struct{})}
}

// opened returns a channel that is closed while the gate is open.
func (g *idleGate) opened() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.ch
}

// set opens or closes the gate.
func (g *idleGate) set(open bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	select {
	case <-g.ch: // open
		if !open {
			g.ch = make(chan struct{})
		}
	default: // closed
		if open {
			close(g.ch)
		}
	}
}

// watchQueue reports new entries in q's stream to the fetch loop while the
// gate is open. It reads with XREAD from the last ID it saw, so it claims
// nothing and cannot miss an entry: one added while it was not reading is
// newer than that ID and shows up on its next read.
//
// last starts at the stream's newest entry when the Server started. While the
// gate is closed the watcher does not read, so last falls behind; its next read
// then also returns entries other workers already claimed and still hold,
// which costs at most one empty sweep per batch of such entries.
func (s *Server) watchQueue(ctx context.Context, q, last string) {
	defer s.wg.Done()
	woken := s.woken[q]
	for {
		select {
		case <-s.gate.opened():
		case <-ctx.Done():
			return
		}
		id, err := s.rdb.WaitStream(ctx, q, last, watchBlock)
		switch {
		case err == nil:
			last = id
			// Flag first, then wake: clearWoken relies on this order.
			woken.Store(true)
			select {
			case s.wake <- struct{}{}:
			default:
			}
		case err == rdb.ErrNoTask:
			// Nothing new within watchBlock; check the gate again.
		case ctx.Err() != nil:
			return
		default:
			// The fetch loop's idle sweep still runs every second, so a failed
			// read costs latency, not tasks. Back off so a Redis outage logs
			// about once a second per queue.
			s.logger.Error("chronos: queue watch failed", "queue", q, "error", err)
			select {
			case <-time.After(watchBlock):
			case <-ctx.Done():
				return
			}
		}
	}
}

// takeWoken moves the woken flags into set, clearing them: after a wake-up the
// fetch loop sweeps exactly those queues. A flag set after this brings its own
// wake-up.
func (s *Server) takeWoken(set map[string]bool) {
	clear(set)
	for q, f := range s.woken {
		if f.Swap(false) {
			set[q] = true
		}
	}
}

// clearWoken drops pending wake-ups right before a sweep of every queue. It
// drains wake before it clears the flags. A watcher sets its flag before it
// sends, so whatever survives is harmless: a flag cleared here was set before
// the sweep, which reads that queue afterwards; a flag set after the clear is
// still set, and its wake-up is still pending. At worst one sweep finds
// nothing.
func (s *Server) clearWoken() {
	select {
	case <-s.wake:
	default:
	}
	for _, f := range s.woken {
		f.Store(false)
	}
}
