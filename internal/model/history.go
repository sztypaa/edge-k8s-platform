package model

import (
	"math"
	"sync"

	"k8s-mqtt-agent/pkg/protocol"
)

// Default success-rate window and Laplace priors.
//
// With alpha = 1 and beta = 0 a new cluster (empty window) starts at the maximum
// SuccessRate = (0 + 1) / (0 + 1 + 0) = 1 and every failure lowers it, e.g. 1 / 2 after
// the first failure and 1 / (N + 1) when all N tasks in a full window failed.
// A cluster that never fails stays at 1, because (n + 1) / (n + 1) = 1.
const (
	DefaultSuccessWindowSize = 20
	DefaultLaplaceAlpha      = 1.0
	DefaultLaplaceBeta       = 0.0
)

// ExecutionTracker maintains a fixed-size sliding window (ring buffer) of the last N task
// outcomes and computes the Laplace-smoothed success rate (s + alpha) / (n + alpha + beta) in O(1).
type ExecutionTracker struct {
	mu        sync.RWMutex
	buf       []bool
	head      int
	count     int
	successes int
	alpha     float64
	beta      float64
}

// NewExecutionTracker creates an [ExecutionTracker] with window size N and Laplace priors alpha, beta.
func NewExecutionTracker(windowSize int, alpha, beta float64) *ExecutionTracker {
	if windowSize <= 0 {
		windowSize = DefaultSuccessWindowSize
	}
	if alpha < 0 || math.IsNaN(alpha) || math.IsInf(alpha, 0) {
		alpha = 0
	}
	if beta < 0 || math.IsNaN(beta) || math.IsInf(beta, 0) {
		beta = 0
	}
	return &ExecutionTracker{
		buf:   make([]bool, windowSize),
		alpha: alpha,
		beta:  beta,
	}
}

// Record pushes a task outcome (true = Succeeded, false = failed / resigned / disconnected best bid) into the window.
func (t *ExecutionTracker) Record(succeeded bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.count == len(t.buf) && t.buf[t.head] {
		t.successes--
	}
	t.buf[t.head] = succeeded
	t.head = (t.head + 1) % len(t.buf)
	if t.count < len(t.buf) {
		t.count++
	}
	if succeeded {
		t.successes++
	}
}

// RecordResult records true iff res.Status == [protocol.TaskStatusSucceeded].
func (t *ExecutionTracker) RecordResult(res protocol.TaskResult) {
	t.Record(res.Status == protocol.TaskStatusSucceeded)
}

// SuccessRate returns the Laplace-smoothed success rate in [0, 1] (or 1.0 when window and priors are 0).
func (t *ExecutionTracker) SuccessRate() float64 {
	t.mu.RLock()
	s, n, alpha, beta := t.successes, t.count, t.alpha, t.beta
	t.mu.RUnlock()

	denom := float64(n) + alpha + beta
	if denom <= 0 {
		return 1.0
	}
	return min(max((float64(s)+alpha)/denom, 0), 1)
}
