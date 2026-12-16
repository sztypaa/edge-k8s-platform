package model

import (
	"fmt"
	"strings"
	"sync"

	"k8s-mqtt-agent/pkg/protocol"
)

// LinkQuality is a static, per-cluster declaration of the network link to the MQTT broker (0 is best).
type LinkQuality uint8

const (
	LinkWired    LinkQuality = iota // stable wired connection
	LinkWiFi                        // Wi-Fi
	LinkUnstable                    // very unreliable signal (train, crowded place)
)

var linkQualityNames = [...]string{"wired", "wifi", "unstable"}

func (q LinkQuality) String() string {
	if int(q) < len(linkQualityNames) {
		return linkQualityNames[q]
	}
	return fmt.Sprintf("LinkQuality(%d)", q)
}

// ParseLinkQuality accepts a name (wired, wifi, unstable) or its number (0, 1, 2).
func ParseLinkQuality(s string) (LinkQuality, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	for i, name := range linkQualityNames {
		if s == name || s == fmt.Sprint(i) {
			return LinkQuality(i), nil
		}
	}
	return 0, fmt.Errorf("invalid link quality %q (wired/0, wifi/1 or unstable/2)", s)
}

// Re-export protocol DTOs as type aliases for backward compatibility within agent packages.
type TaskCFP = protocol.TaskCFP
type BidPayload = protocol.BidPayload
type AckPayload = protocol.AckPayload
type TaskResult = protocol.TaskResult

// ClusterResources holds the current resource, cache, and reliability state of a cluster
// used by an objective function to score an auction bid.
type ClusterResources struct {
	AvailCPUMilli int64
	AvailMemMiB   int64
	TotalCPUMilli int64
	TotalMemMiB   int64
	ImageCached   bool
	SuccessRate   float64
	LinkQuality   LinkQuality
}

// CanFit checks if task specified by [protocol.TaskCFP] can fit in cluster.
func (r ClusterResources) CanFit(task protocol.TaskCFP) bool {
	return r.AvailCPUMilli >= task.MinCPUMilli && r.AvailMemMiB >= task.MinMemMiB
}

// ReservationTracker is used to keep track how much resources each task requires
type ReservationTracker struct {
	mu    sync.Mutex					// mutex
	tasks map[string]protocol.TaskCFP	// map of [protocol.TaskCFP]
}

// NewReservationTracker creates new [ReservationTracker]
func NewReservationTracker() *ReservationTracker {
	return &ReservationTracker{
		tasks: make(map[string]protocol.TaskCFP),
	}
}

// Reserve adds task to [ReservationTracker]
func (r *ReservationTracker) Reserve(task protocol.TaskCFP) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tasks[task.TaskID] = task
}

// ReserveIfFits checks whether res can fit task and reserves it atomically within ReservationTracker.
func (r *ReservationTracker) ReserveIfFits(res ClusterResources, task protocol.TaskCFP) (bool, string) {
	if !res.CanFit(task) {
		return false, fmt.Sprintf("insufficient resources (avail CPU: %dm, Mem: %dMiB, required CPU: %dm, Mem: %dMiB)",
			res.AvailCPUMilli, res.AvailMemMiB, task.MinCPUMilli, task.MinMemMiB)
	}
	r.Reserve(task)
	return true, ""
}

// Release removes task specified by taskID from [ReservationTracker]
func (r *ReservationTracker) Release(taskID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.tasks, taskID)
}

// Has reports whether taskID currently holds an active reservation.
func (r *ReservationTracker) Has(taskID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.tasks[taskID]
	return ok
}

// ReserveTotals returns total CPU millis and memory reserved by [ReservationTracker]
func (r *ReservationTracker) ReservedTotals() (int64, int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var cpu, mem int64
	for _, t := range r.tasks {
		cpu += t.MinCPUMilli
		mem += t.MinMemMiB
	}
	return cpu, mem
}
