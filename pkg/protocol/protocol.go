package protocol

import (
	"fmt"
	"sync/atomic"
	"time"
)

const (
	// Default platform network settings
	DefaultMQTTBroker = "tcp://localhost:1883"
	DefaultHTTPAddr   = ":8080"

	// Default credentials for MQTT broker authentication
	DefaultMQTTUser = "clusterless_admin"
	DefaultMQTTPass = "zaq1@WSX"

	// MQTT protocol configuration parameters
	MQTTQoS           = 1
	MQTTRetryInterval = 5 * time.Second
	MQTTKeepAlive     = 60 * time.Second

	// Platform MQTT topics
	TopicPrefix     = "edge/"
	TopicAll        = TopicPrefix + "#"
	TopicSubmit     = TopicPrefix + "tasks/submit"
	TopicResults    = TopicPrefix + "tasks/results"
	TopicCFP        = TopicPrefix + "auction/announce"
	TopicBids       = TopicPrefix + "auction/bids"
	TopicAck        = TopicPrefix + "auction/ack"
	TopicExecuteFmt = TopicPrefix + "clusters/%s/execute"

	// Acknowledgment statuses (two-phase dispatch)
	AckStatusAccepted = "ACK"
	AckStatusResigned = "RES"

	// Task execution outcome statuses (TaskResult.Status)
	TaskStatusSucceeded      = "Succeeded"
	TaskStatusFailed         = "Failed"
	TaskStatusTimeout        = "Timeout"
	TaskStatusFailedToCreate = "FailedToCreate"

	// Auctioneer strategy identifiers
	StrategyRankingFallback = "fallback"
	StrategyReauction       = "reauction"
	DefaultStrategy         = StrategyRankingFallback

	// Default auction timing and retry parameters
	DefaultBiddingDuration    = 1 * time.Second
	DefaultAckTimeout         = 3 * time.Second
	DefaultExecutionTimeout   = 2 * time.Minute
	DefaultMaxReauctions      = 3
	DefaultQueueTimeout       = 15 * time.Second
	DefaultQueueRetryInterval = 2 * time.Second

	// Default HTTP submit endpoint and task request fallbacks
	EndpointSubmit   = "/submit"
	DefaultTaskImage = "busybox:latest"

	// Default task requirements used by the dispatcher when the request leaves them empty
	DefaultTaskMinCPUMilli = int64(200)
	DefaultTaskMinMemMiB   = int64(128)
)

// DefaultTaskCommand returns a copy of the default command executed when TaskCFP.Command is empty.
func DefaultTaskCommand() []string {
	return []string{"sh", "-c", "echo 'Running serverless task...'; sleep 2; echo 'Task done'"}
}

// TopicExecute returns the MQTT topic used to dispatch a task to a specific cluster.
func TopicExecute(clusterID string) string {
	return fmt.Sprintf(TopicExecuteFmt, clusterID)
}

// TaskCFP represents a Call For Proposal published by the dispatcher.
type TaskCFP struct {
	TaskID          string   `json:"task_id"`
	OriginClusterID string   `json:"origin_cluster_id,omitempty"`
	Image           string   `json:"image"`
	Command         []string `json:"command"`
	MinCPUMilli     int64    `json:"min_cpu_milli"`
	MinMemMiB       int64    `json:"min_mem_mib"`
}

var taskIDSeq atomic.Uint64

// ApplyDefaults populates empty or zero TaskCFP fields with platform defaults.
func (t *TaskCFP) ApplyDefaults() {
	if t.TaskID == "" {
		t.TaskID = fmt.Sprintf("job-%d-%d", time.Now().UnixMilli(), taskIDSeq.Add(1))
	}
	if t.Image == "" {
		t.Image = DefaultTaskImage
	}
	if len(t.Command) == 0 {
		t.Command = DefaultTaskCommand()
	}
	if t.MinCPUMilli == 0 {
		t.MinCPUMilli = DefaultTaskMinCPUMilli
	}
	if t.MinMemMiB == 0 {
		t.MinMemMiB = DefaultTaskMinMemMiB
	}
}

// BidPayload represents an auction offer submitted by a cluster.
type BidPayload struct {
	TaskID        string  `json:"task_id"`
	ClusterID     string  `json:"cluster_id"`
	AvailCPUMilli int64   `json:"avail_cpu_milli"`
	AvailMemMiB   int64   `json:"avail_mem_mib"`
	TotalCPUMilli int64   `json:"total_cpu_milli"`
	TotalMemMiB   int64   `json:"total_mem_mib"`
	ImageCached   bool    `json:"image_cached"`
	SuccessRate   float64 `json:"success_rate"`
	LinkQuality   uint8   `json:"link_quality"`
	Score         int64   `json:"score"`
}

// AckPayload represents a confirmation (ACK) or resignation (RES) from the winning cluster.
type AckPayload struct {
	TaskID    string `json:"task_id"`
	ClusterID string `json:"cluster_id"`
	Status    string `json:"status"` // "ACK" | "RES"
	Reason    string `json:"reason,omitempty"`
}

// TaskResult represents the final execution outcome published by the executing cluster.
type TaskResult struct {
	TaskID     string `json:"task_id"`
	ClusterID  string `json:"cluster_id"`
	Status     string `json:"status"`
	DurationMs int64  `json:"duration_ms"`
}
