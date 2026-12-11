package base

import (
	"encoding/json"
	"time"
)

// TaskState is the lifecycle stage of a task.
type TaskState int

const (
	StatePending   TaskState = iota + 1 // in the stream, awaiting a worker
	StateActive                         // read by a worker (in the consumer group PEL)
	StateCompleted                      // finished successfully
	StateRetry                          // failed, awaiting retry (M2)
	StateArchived                       // dead-letter (M2)
	StateScheduled                      // delayed, awaiting its time (M3)
)

// String returns the lowercase name of the state.
func (s TaskState) String() string {
	switch s {
	case StatePending:
		return "pending"
	case StateActive:
		return "active"
	case StateCompleted:
		return "completed"
	case StateRetry:
		return "retry"
	case StateArchived:
		return "archived"
	case StateScheduled:
		return "scheduled"
	default:
		return "unknown"
	}
}

// ChainLink is one pending successor task, carried inside its predecessor's
// message (so a dead-lettered link that is re-run naturally resumes the chain).
// It is a serializable snapshot of the enqueue parameters taken when the chain
// was built.
type ChainLink struct {
	Kind      string `json:"kind"`
	Payload   []byte `json:"payload"`
	Queue     string `json:"queue"`
	MaxRetry  int    `json:"max_retry"`
	NoArchive bool   `json:"no_archive,omitempty"`
	Retention int64  `json:"retention,omitempty"` // seconds
	Delay     int64  `json:"delay,omitempty"`     // seconds before the link runs

	// Group, when non-empty, turns this link into a parallel stage: the
	// members run concurrently and the link's own task fields (Kind, Payload,
	// Queue, ...) describe the stage's fan-in callback instead of a single
	// successor. The callback inherits the chain's remaining tail.
	Group []GroupMemberLink `json:"group,omitempty"`
}

// GroupMemberLink freezes one parallel-stage member's enqueue parameters
// (the single-task subset of ChainLink; members are never NoArchive — a
// discarded member would strand the group).
type GroupMemberLink struct {
	Kind      string `json:"kind"`
	Payload   []byte `json:"payload"`
	Queue     string `json:"queue"`
	MaxRetry  int    `json:"max_retry"`
	Retention int64  `json:"retention,omitempty"` // seconds
	Delay     int64  `json:"delay,omitempty"`     // seconds before the member runs
}

// TaskMessage is the canonical, serialized representation of a task stored in
// the task HASH.
type TaskMessage struct {
	ID      string    `json:"id"`
	Kind    string    `json:"kind"`
	Payload []byte    `json:"payload"`
	Queue   string    `json:"queue"`
	State   TaskState `json:"state"`

	// Retried is the number of retries already scheduled for this task.
	Retried int `json:"retried"`
	// MaxRetry is the maximum number of retries before the task is dead-lettered.
	MaxRetry int `json:"max_retry"`
	// NoArchive, when true, discards the task on retry exhaustion instead of
	// storing it in the archived ZSET (the OnDeadLetter hook still fires).
	NoArchive bool `json:"no_archive"`
	// UniqueKey is the full Redis key of this task's deduplication lock, or ""
	// if the task is not unique. It is released when the task reaches a terminal
	// state (completed / archived / discarded).
	UniqueKey string `json:"unique_key"`
	// LastErr is the error message from the most recent failed attempt. It is
	// persisted so the Inspector and Web UI can show why a task was retried or
	// dead-lettered. Empty until the first failure.
	LastErr string `json:"last_err,omitempty"`
	// Retention is how long (in seconds) a successfully completed task is kept
	// in the completed ZSET for inspection. 0 (default) deletes it immediately.
	Retention int64 `json:"retention,omitempty"`
	// CompletedAt is the unix time the task finished successfully. Set only
	// when the task is kept (Retention > 0).
	CompletedAt int64 `json:"completed_at,omitempty"`
	// RetryUntilMs, when non-zero, is the unix time in milliseconds a retry
	// must start before: a failure whose next retry could start at or after it
	// is dead-lettered instead. The scheduler sets it to a
	// WithSkipIfStillRunning schedule's next trigger, so a failing run gives way
	// to that trigger rather than holding it off through a long backoff.
	RetryUntilMs int64 `json:"retry_until_ms,omitzero"`
	// LegacyRetryUntil is RetryUntilMs in unix seconds, as v1.3 and earlier
	// wrote it. It is only read, for tasks enqueued before an upgrade. Remove
	// in v1.5.0.
	LegacyRetryUntil int64 `json:"retry_until,omitzero"`

	// Chain holds this task's pending successors: Chain[0] is enqueued when
	// this task succeeds, carrying Chain[1:] as its own tail. Empty for tasks
	// outside a chain and for the last link.
	Chain []ChainLink `json:"chain,omitempty"`
	// ChainID identifies the chain this task belongs to; successor task IDs are
	// deterministic ("<chain_id>:<index>") so a redelivered predecessor cannot
	// enqueue its successor twice.
	ChainID string `json:"chain_id,omitempty"`
	// ChainIndex is this task's position in its chain (0-based).
	ChainIndex int `json:"chain_index,omitempty"`

	// GroupID identifies the group this task is a member of ("" = not grouped).
	// Member task IDs are deterministic ("<group_id>:m<i>"), the callback's is
	// "<group_id>:cb".
	GroupID string `json:"group_id,omitempty"`
	// GroupQueue is the queue whose hash slot holds the group's pending-member
	// SET (= the callback's queue), so a completing member knows where to report.
	GroupQueue string `json:"group_queue,omitempty"`
	// GroupCallback is the callback task snapshot, carried by every member; the
	// member that empties the pending SET creates it (create-if-absent).
	GroupCallback *ChainLink `json:"group_callback,omitempty"`

	// Result is the handler's returned value (JSON), set on success by
	// AddHandlerR handlers. It is relayed to the chain successor's PrevResult
	// and the group result HASH before ack, and persists with the task only
	// when the task itself is retained.
	Result []byte `json:"result,omitempty"`
	// PrevResult carries the previous chain link's Result (nil on the first
	// link or when the predecessor produced no result).
	PrevResult []byte `json:"prev_result,omitempty"`
	// GroupResults carries every member's Result in Add order (nil entry =
	// that member produced no result). Set on the callback message when the
	// group completes; nil when no member produced a result.
	GroupResults [][]byte `json:"group_results,omitempty"`
	// GroupIndex is this member's position in its group (Add order, 0-based).
	GroupIndex int `json:"group_index"`
	// GroupSize is the group's member count, carried by every member so the
	// completion script can assemble GroupResults in order.
	GroupSize int `json:"group_size,omitempty"`
	// GroupMemberID is the pending-SET entry this task reports against when it
	// completes a group. For a flat member it equals the task's own ID and may
	// be empty (CompleteGroupMember falls back to ID). For a chain member it is
	// the member slot "<groupID>:m<j>", distinct from the terminal link's own
	// ID "<groupID>:m<j>:<i>".
	GroupMemberID string `json:"group_member_id,omitempty"`
	// GroupCallbackChain is the chain tail the group's callback must inherit,
	// carried by every member of a chain-embedded group stage. The completion
	// script copies it onto the callback message (with ChainID/ChainIndex) so
	// the chain continues after the fan-in.
	GroupCallbackChain []ChainLink `json:"group_cb_chain,omitempty"`
}

// RetryDeadline returns the time a retry must start before, or the zero time
// if the task has none. It reads RetryUntilMs, or LegacyRetryUntil for a task
// enqueued before the upgrade to milliseconds.
func (m *TaskMessage) RetryDeadline() time.Time {
	switch {
	case m.RetryUntilMs > 0:
		return time.UnixMilli(m.RetryUntilMs)
	case m.LegacyRetryUntil > 0:
		return time.Unix(m.LegacyRetryUntil, 0)
	}
	return time.Time{}
}

// EncodeMessage serializes a TaskMessage for storage in Redis.
func EncodeMessage(m *TaskMessage) ([]byte, error) {
	return json.Marshal(m)
}

// DecodeMessage deserializes a TaskMessage read from Redis.
func DecodeMessage(b []byte) (*TaskMessage, error) {
	var m TaskMessage
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	return &m, nil
}
