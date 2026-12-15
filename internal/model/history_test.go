package model

import (
	"math"
	"sync"
	"testing"

	"k8s-mqtt-agent/pkg/protocol"
)

func TestExecutionTrackerLaplaceAndWindowEviction(t *testing.T) {
	tr := NewExecutionTracker(4, 1.0, 1.0) // (s + 1) / (n + 2)
	check := func(want float64) {
		t.Helper()
		if got := tr.SuccessRate(); math.Abs(got-want) > 1e-9 {
			t.Fatalf("SuccessRate() = %v, want %v", got, want)
		}
	}

	check(0.5)
	tr.RecordResult(protocol.TaskResult{Status: protocol.TaskStatusSucceeded})
	tr.RecordResult(protocol.TaskResult{Status: protocol.TaskStatusSucceeded})
	check(0.75) // (2+1)/(2+2)

	tr.Record(false) // resignation / disconnect
	tr.RecordResult(protocol.TaskResult{Status: protocol.TaskStatusFailed})
	check(0.5) // (2+1)/(4+2)

	// Evict the two initial successes with two failures -> s=0, n=4
	tr.RecordResult(protocol.TaskResult{Status: protocol.TaskStatusTimeout})
	tr.Record(false)
	check(1.0 / 6.0)

	// Recover with 4 successes -> s=4, n=4
	for i := 0; i < 4; i++ {
		tr.Record(true)
	}
	check(5.0 / 6.0)
}

func TestExecutionTrackerConcurrency(t *testing.T) {
	tr := NewExecutionTracker(8, 0, 0)
	if tr.SuccessRate() != 1.0 {
		t.Fatalf("empty zero-prior tracker = %v, want 1.0", tr.SuccessRate())
	}
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				tr.Record(i%2 == 0)
				_ = tr.SuccessRate()
			}
		}()
	}
	wg.Wait()
}

func TestExecutionTrackerDefaultsStartAtMaxAndDropOnFailure(t *testing.T) {
	tr := NewExecutionTracker(DefaultSuccessWindowSize, DefaultLaplaceAlpha, DefaultLaplaceBeta)
	check := func(want float64) {
		t.Helper()
		if got := tr.SuccessRate(); math.Abs(got-want) > 1e-9 {
			t.Fatalf("SuccessRate() = %v, want %v", got, want)
		}
	}

	check(1.0) // new cluster starts at the maximum
	tr.Record(true)
	check(1.0) // successes keep it at the maximum
	tr.Record(false)
	check(2.0 / 3.0) // (1+1)/(2+1)

	for i := 0; i < DefaultSuccessWindowSize; i++ {
		tr.Record(false)
	}
	check(1.0 / float64(DefaultSuccessWindowSize+1)) // full window of failures
}
