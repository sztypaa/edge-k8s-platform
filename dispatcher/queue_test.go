package main

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"dispatcher/strategy"
	"k8s-mqtt-agent/pkg/protocol"
)

type stubSession struct {
	taskID string
	bids   []protocol.BidPayload
	result *protocol.TaskResult
}

func (s *stubSession) TaskID() string                                           { return s.taskID }
func (s *stubSession) PublishCFP(ctx context.Context, t protocol.TaskCFP) error { return nil }
func (s *stubSession) CollectBids(ctx context.Context, d time.Duration) ([]protocol.BidPayload, error) {
	return s.bids, nil
}
func (s *stubSession) Dispatch(ctx context.Context, c string, t protocol.TaskCFP) error { return nil }
func (s *stubSession) AwaitAck(ctx context.Context, c string, d time.Duration) (protocol.AckPayload, error) {
	return protocol.AckPayload{TaskID: s.taskID, ClusterID: c, Status: protocol.AckStatusAccepted}, nil
}
func (s *stubSession) AwaitResult(ctx context.Context, d time.Duration) (*protocol.TaskResult, error) {
	return s.result, nil
}

type stubManager struct {
	mu       sync.Mutex
	onCreate func(task protocol.TaskCFP) *stubSession
	onClean  func(task protocol.TaskCFP)
}

func (m *stubManager) NewAuction(ctx context.Context, task protocol.TaskCFP) (strategy.AuctionSession, func(), error) {
	m.mu.Lock()
	s := m.onCreate(task)
	m.mu.Unlock()
	cleanup := func() {
		if m.onClean != nil {
			m.onClean(task)
		}
	}
	return s, cleanup, nil
}

func TestDispatcherFIFOQueue_RetryAndOrder(t *testing.T) {
	var mu sync.Mutex
	resourcesAvailable := false
	var allocatedOrder []string

	mgr := &stubManager{
		onCreate: func(task protocol.TaskCFP) *stubSession {
			mu.Lock()
			avail := resourcesAvailable
			if avail {
				allocatedOrder = append(allocatedOrder, task.TaskID)
			}
			mu.Unlock()

			if !avail {
				return &stubSession{taskID: task.TaskID, bids: nil}
			}
			return &stubSession{
				taskID: task.TaskID,
				bids: []protocol.BidPayload{
					{TaskID: task.TaskID, ClusterID: "cluster-1", Score: 800},
				},
				result: &protocol.TaskResult{
					TaskID:     task.TaskID,
					ClusterID:  "cluster-1",
					Status:     protocol.TaskStatusSucceeded,
					DurationMs: 15,
				},
			}
		},
	}

	strat := &strategy.RankingFallbackStrategy{
		BiddingDuration: 5 * time.Millisecond,
		AckTimeout:      50 * time.Millisecond,
		ExecTimeout:     50 * time.Millisecond,
	}

	d := NewDispatcherWithQueue(nil, strat, 500*time.Millisecond, 200*time.Millisecond)
	d.auctionMgr = mgr
	defer d.Close()

	var wg sync.WaitGroup
	tasks := []string{"task-1", "task-2", "task-3"}
	for _, id := range tasks {
		wg.Add(1)
		go func(taskID string) {
			defer wg.Done()
			res, err := d.runAuction(context.Background(), protocol.TaskCFP{TaskID: taskID})
			if err != nil {
				t.Errorf("Task %s failed: %v", taskID, err)
				return
			}
			if res.ClusterID != "cluster-1" {
				t.Errorf("Expected cluster-1, got %s", res.ClusterID)
			}
		}(id)
		time.Sleep(15 * time.Millisecond)
	}

	mu.Lock()
	resourcesAvailable = true
	mu.Unlock()
	d.notifyResourcesFreed()

	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(allocatedOrder) != len(tasks) {
		t.Fatalf("Expected %d allocated tasks, got %v", len(tasks), allocatedOrder)
	}
	for i := range tasks {
		if allocatedOrder[i] != tasks[i] {
			t.Fatalf("Expected FIFO order %v, got %v", tasks, allocatedOrder)
		}
	}
}

func TestDispatcherFIFOQueue_Timeout(t *testing.T) {
	mgr := &stubManager{
		onCreate: func(task protocol.TaskCFP) *stubSession {
			return &stubSession{taskID: task.TaskID, bids: nil}
		},
	}

	strat := &strategy.RankingFallbackStrategy{
		BiddingDuration: 5 * time.Millisecond,
		AckTimeout:      50 * time.Millisecond,
		ExecTimeout:     50 * time.Millisecond,
	}

	d := NewDispatcherWithQueue(nil, strat, 50*time.Millisecond, 20*time.Millisecond)
	d.auctionMgr = mgr
	defer d.Close()

	_, err := d.runAuction(context.Background(), protocol.TaskCFP{TaskID: "task-expire"})
	if !errors.Is(err, strategy.ErrQueueTimeout) {
		t.Fatalf("Expected ErrQueueTimeout, got: %v", err)
	}
}

func TestDispatcherFIFOQueue_CancelRaceDoesNotLeakSession(t *testing.T) {
	var mu sync.Mutex
	created := 0
	cleaned := 0
	attempt := 0

	mgr := &stubManager{
		onCreate: func(task protocol.TaskCFP) *stubSession {
			mu.Lock()
			created++
			attempt++
			curAttempt := attempt
			mu.Unlock()

			// First attempt per task fails (enters queue); retry succeeds right as context cancels.
			if curAttempt%2 == 1 {
				return &stubSession{taskID: task.TaskID, bids: nil}
			}
			return &stubSession{
				taskID: task.TaskID,
				bids: []protocol.BidPayload{
					{TaskID: task.TaskID, ClusterID: "cluster-1", Score: 900},
				},
				result: &protocol.TaskResult{
					TaskID:     task.TaskID,
					ClusterID:  "cluster-1",
					Status:     protocol.TaskStatusSucceeded,
					DurationMs: 5,
				},
			}
		},
		onClean: func(task protocol.TaskCFP) {
			mu.Lock()
			cleaned++
			mu.Unlock()
		},
	}

	strat := &strategy.RankingFallbackStrategy{
		BiddingDuration: 2 * time.Millisecond,
		AckTimeout:      20 * time.Millisecond,
		ExecTimeout:     20 * time.Millisecond,
	}

	d := NewDispatcherWithQueue(nil, strat, 200*time.Millisecond, 5*time.Millisecond)
	d.auctionMgr = mgr
	defer d.Close()

	for i := 0; i < 30; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 7*time.Millisecond)
		_, _ = d.runAuction(ctx, protocol.TaskCFP{TaskID: "race-task"})
		cancel()
	}

	// Wait briefly for any in-flight worker iteration to finish cleanup
	time.Sleep(20 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if created != cleaned {
		t.Fatalf("Session leak detected: created %d sessions, but cleaned %d", created, cleaned)
	}
}
