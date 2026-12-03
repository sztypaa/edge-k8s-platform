package distributed_agent

import (
	"context"
	"errors"
	"time"

	"k8s-mqtt-agent/internal/model"
	"k8s-mqtt-agent/pkg/protocol"
)

var (
	ErrQueueTimeout   = errors.New("task queue timeout exceeded")
	ErrLeaseTimeout   = errors.New("task execution lease timeout exceeded")
	ErrConnectionLost = errors.New("mqtt broker connection lost")
	ErrNotConnected   = errors.New("agent is not connected to mqtt broker")
)

// ResourceProvider abstracts cluster resource inspection and local image cache tracking.
type ResourceProvider interface {
	ResourcesForImage(reservations *model.ReservationTracker, image string) (model.ClusterResources, error)
	MarkImageCached(image string)
}

// PodExecutor abstracts running a single function Pod to completion.
type PodExecutor interface {
	Execute(ctx context.Context, task protocol.TaskCFP) protocol.TaskResult
}

// TaskEntry represents the local board state of an active task.
type TaskEntry struct {
	Task            protocol.TaskCFP
	SubmittedAtNano int64
	QueueDeadline   time.Time

	State   protocol.TaskState
	Attempt int

	// OPEN state fields
	BiddingDeadline time.Time
	TopBidderID     string
	TopBidderSince  time.Time
	Bids            map[string]protocol.BidRecord

	// CLAIMING and TAKEN state fields
	BestClaim     protocol.BidRecord
	ClaimDeadline time.Time
	LeaseDeadline time.Time
}

// TombstoneEntry remembers finished or expired tasks for DefaultTombstoneTTL
// to prevent duplicate execution from delayed or replayed events.
type TombstoneEntry struct {
	TaskID    string
	Attempt   int
	Result    protocol.TaskResult
	ExpiresAt time.Time
	Status    string
}

// OutgoingMessage wraps a BoardEvent queued for publication by publisherLoop.
type OutgoingMessage struct {
	Topic    string
	Event    protocol.BoardEvent
	Critical bool
}

type runningPodInfo struct {
	Attempt int
	Image   string
}

type podFinishedMsg struct {
	TaskID  string
	Attempt int
	Result  protocol.TaskResult
}

type httpWaiter struct {
	Result protocol.TaskResult
	Err    error
}

type submitCmd struct {
	Task protocol.TaskCFP
}

type externalSubmitCmd struct {
	Task protocol.TaskCFP
}

type connStateMsg struct {
	Connected bool
}

type connResetMsg struct{}
