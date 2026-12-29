package protocol

import "time"

const (
	// TopicBoardEvents is the shared MQTT event stream for the Decentralized Reactive Auction Board (DRAB).
	TopicBoardEvents = TopicPrefix + "board/events"

	// Default timing and retry constants for DRAB.
	DefaultBiddingWindow = 250 * time.Millisecond
	DefaultRebidWindow   = 150 * time.Millisecond
	DefaultClaimWindow   = 100 * time.Millisecond
	DefaultClaimTimeout  = 350 * time.Millisecond
	DefaultLeaseGrace    = 5 * time.Second
	DefaultTombstoneTTL  = 5 * time.Minute
	DefaultBoardTick     = 25 * time.Millisecond
	DefaultMaxAttempts   = 3

	// Default refresh of the K8s resource snapshot and TTL of a freshly pulled image in the local cache.
	DefaultMetricsRefreshInterval = 1 * time.Second
	DefaultLocalImageCacheTTL     = 30 * time.Second
)

// EventType identifies a message type on TopicBoardEvents.
type EventType string

const (
	EventTaskSubmit    EventType = "TASK_SUBMIT"
	EventBidUpdate     EventType = "BID_UPDATE"
	EventTaskTaken     EventType = "TASK_TAKEN"
	EventTaskCompleted EventType = "TASK_COMPLETED"
	EventTaskExpired   EventType = "TASK_EXPIRED"
)

// TaskState represents the lifecycle state of a task on the local board replica.
type TaskState string

const (
	TaskStateOpen     TaskState = "OPEN"
	TaskStateClaiming TaskState = "CLAIMING"
	TaskStateTaken    TaskState = "TAKEN"
)

// BidRecord stores an active bid placed by a cluster for a task round.
type BidRecord struct {
	ClusterID   string `json:"cluster_id"`
	Attempt     int    `json:"attempt"`
	Score       int64  `json:"score"`
	ImageCached bool   `json:"image_cached"`
}

// BidUpdate represents a bid evaluation or withdrawal piggybacked on board events.
type BidUpdate struct {
	Attempt     int   `json:"attempt"`
	Score       int64 `json:"score"`
	ImageCached bool  `json:"image_cached,omitempty"`
	Withdraw    bool  `json:"withdraw,omitempty"`
}

// BoardEvent is the unified envelope for all DRAB messages published on TopicBoardEvents.
type BoardEvent struct {
	EventID         string    `json:"event_id"`
	Type            EventType `json:"type"`
	SenderClusterID string    `json:"sender_cluster_id"`
	SeqNo           uint64    `json:"seq_no"`
	SentAtUnixMs    int64     `json:"sent_at_unix_ms"`
	Attempt         int       `json:"attempt,omitempty"`

	// TASK_SUBMIT fields
	Task            *TaskCFP `json:"task,omitempty"`
	SubmittedAtNano int64    `json:"submitted_at_nano,omitempty"`
	QueueTTLMs      int64    `json:"queue_ttl_ms,omitempty"`

	// TASK_TAKEN fields
	TaskID           string `json:"task_id,omitempty"`
	ClaimScore       int64  `json:"claim_score,omitempty"`
	ClaimImageCached bool   `json:"claim_image_cached,omitempty"`

	// TASK_COMPLETED and TASK_EXPIRED fields
	Result *TaskResult `json:"result,omitempty"`

	// Piggybacked bid updates keyed by TaskID
	UpdatedBids map[string]BidUpdate `json:"updated_bids,omitempty"`
}

// IsBetterBid defines the strict total order over bids and claims:
// higher Score wins, ties break lexicographically by smaller ClusterID.
func IsBetterBid(a, b BidRecord) bool {
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	return a.ClusterID < b.ClusterID
}

// IsEarlierTask defines the deterministic FIFO order over queued tasks.
func IsEarlierTask(aSubmitted int64, aID string, bSubmitted int64, bID string) bool {
	if aSubmitted != bSubmitted {
		return aSubmitted < bSubmitted
	}
	return aID < bID
}
