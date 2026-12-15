package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s-mqtt-agent/internal/config"
	"k8s-mqtt-agent/internal/model"
	"k8s-mqtt-agent/pkg/protocol"
)

type fakeResources struct {
	mu           sync.Mutex
	totalCPU     int64
	totalMem     int64
	usedCPU      int64
	usedMem      int64
	cachedImages map[string]bool
}

func newFakeResources(totalCPU, totalMem int64, cached ...string) *fakeResources {
	m := make(map[string]bool, len(cached))
	for _, img := range cached {
		m[img] = true
	}
	return &fakeResources{
		totalCPU:     totalCPU,
		totalMem:     totalMem,
		cachedImages: m,
	}
}

func (f *fakeResources) ResourcesForImage(reservations *model.ReservationTracker, image string) (model.ClusterResources, error) {
	f.mu.Lock()
	totalCPU := f.totalCPU
	totalMem := f.totalMem
	usedCPU := f.usedCPU
	usedMem := f.usedMem
	cached := f.cachedImages[image]
	f.mu.Unlock()

	var resCPU, resMem int64
	if reservations != nil {
		resCPU, resMem = reservations.ReservedTotals()
	}

	return model.ClusterResources{
		AvailCPUMilli: max(int64(0), totalCPU-usedCPU-resCPU),
		AvailMemMiB:   max(int64(0), totalMem-usedMem-resMem),
		TotalCPUMilli: totalCPU,
		TotalMemMiB:   totalMem,
		ImageCached:   cached,
	}, nil
}

func (f *fakeResources) MarkImageCached(image string) {
	if image == "" {
		return
	}
	f.mu.Lock()
	f.cachedImages[image] = true
	f.mu.Unlock()
}

type fakeExecutor struct {
	clusterID string
	timeout   time.Duration
	runFn     func(ctx context.Context, task protocol.TaskCFP) (string, int64)

	mu            sync.Mutex
	activePerTask map[string]int
	maxPerTask    map[string]int
	runsPerTask   map[string]int
	totalRuns     int
}

func newFakeExecutor(clusterID string, runFn func(ctx context.Context, task protocol.TaskCFP) (string, int64)) *fakeExecutor {
	return &fakeExecutor{
		clusterID:     clusterID,
		timeout:       2 * time.Second,
		runFn:         runFn,
		activePerTask: make(map[string]int),
		maxPerTask:    make(map[string]int),
		runsPerTask:   make(map[string]int),
	}
}

func (e *fakeExecutor) Execute(ctx context.Context, task protocol.TaskCFP) protocol.TaskResult {
	execCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	e.mu.Lock()
	e.activePerTask[task.TaskID]++
	if e.activePerTask[task.TaskID] > e.maxPerTask[task.TaskID] {
		e.maxPerTask[task.TaskID] = e.activePerTask[task.TaskID]
	}
	e.runsPerTask[task.TaskID]++
	e.totalRuns++
	e.mu.Unlock()

	defer func() {
		e.mu.Lock()
		e.activePerTask[task.TaskID]--
		e.mu.Unlock()
	}()

	var status string
	var dur int64
	if e.runFn != nil {
		status, dur = e.runFn(execCtx, task)
	} else {
		time.Sleep(15 * time.Millisecond)
		status, dur = protocol.TaskStatusSucceeded, 15
	}
	return protocol.TaskResult{
		TaskID:     task.TaskID,
		ClusterID:  e.clusterID,
		Status:     status,
		DurationMs: dur,
	}
}

type busNode struct {
	engine    *BoardEngine
	connected bool
}

type fakeBus struct {
	mu           sync.Mutex
	nodes        map[string]*busNode
	events       []protocol.BoardEvent
	deliverHook  func(sender, recipient string, ev protocol.BoardEvent) time.Duration
	reverseClaim bool
}

func newFakeBus() *fakeBus {
	return &fakeBus{
		nodes: make(map[string]*busNode),
	}
}

func (b *fakeBus) attach(ctx context.Context, eng *BoardEngine) {
	b.mu.Lock()
	b.nodes[eng.clusterID] = &busNode{engine: eng, connected: true}
	b.mu.Unlock()

	eng.NotifyConnected()

	go func() {
		outbox := eng.Outbox()
		for {
			select {
			case <-ctx.Done():
				return
			case <-eng.Done():
				return
			case msg := <-outbox:
				b.mu.Lock()
				senderNode := b.nodes[eng.clusterID]
				isConn := senderNode != nil && senderNode.connected
				b.mu.Unlock()

				if !isConn {
					if msg.Critical {
						eng.BufferOffline(msg.Event)
					}
					continue
				}

				b.mu.Lock()
				b.events = append(b.events, msg.Event)
				targets := make([]string, 0, len(b.nodes))
				for id, n := range b.nodes {
					if n.connected {
						targets = append(targets, id)
					}
				}
				hook := b.deliverHook
				reverseClaim := b.reverseClaim
				b.mu.Unlock()

				for _, rid := range targets {
					recipient := rid
					delay := time.Duration(0)
					if hook != nil {
						delay = hook(eng.clusterID, recipient, msg.Event)
					} else if reverseClaim && msg.Event.Type == protocol.EventTaskTaken && recipient != eng.clusterID {
						// Deliver self-echo immediately and peer TASK_TAKEN after a short delay
						// so both nodes receive their own TASK_TAKEN first.
						delay = 10 * time.Millisecond
					}

					b.mu.Lock()
					n := b.nodes[recipient]
					b.mu.Unlock()
					if n == nil {
						continue
					}

					if delay > 0 {
						go func(target *busNode, d time.Duration, ev protocol.BoardEvent) {
							time.Sleep(d)
							b.mu.Lock()
							stillConn := target.connected
							b.mu.Unlock()
							if stillConn {
								target.engine.EnqueueMQTTEvent(ev)
							}
						}(n, delay, msg.Event)
					} else {
						n.engine.EnqueueMQTTEvent(msg.Event)
					}
				}
			}
		}
	}()
}

func (b *fakeBus) disconnect(clusterID string) {
	b.mu.Lock()
	n := b.nodes[clusterID]
	if n != nil {
		n.connected = false
	}
	b.mu.Unlock()
	if n != nil {
		n.engine.NotifyDisconnected()
	}
}

func (b *fakeBus) reconnect(clusterID string) {
	b.mu.Lock()
	n := b.nodes[clusterID]
	if n != nil {
		n.connected = true
	}
	b.mu.Unlock()
	if n != nil {
		n.engine.NotifyConnected()
	}
}

func (b *fakeBus) eventCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.events)
}

func testConfig(clusterID string) Config {
	return Config{
		Config: config.Config{
			ClusterID: clusterID,
			Scoring:   config.DefaultScoringConfig(),
		},
		AllowLocalExecution: true,
		BiddingWindow:       40 * time.Millisecond,
		RebidWindow:         30 * time.Millisecond,
		ClaimWindow:         35 * time.Millisecond,
		ClaimTimeout:        90 * time.Millisecond,
		QueueTimeout:        2 * time.Second,
		ExecutionTimeout:    2 * time.Second,
		LeaseGrace:          100 * time.Millisecond,
		TombstoneTTL:        5 * time.Second,
		BoardTick:           5 * time.Millisecond,
		MaxAttempts:         3,
	}
}

func TestWarmStartAndZeroIdleOverhead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bus := newFakeBus()
	exec1 := newFakeExecutor("rpi-1", nil)
	exec2 := newFakeExecutor("rpi-2", nil)

	eng1 := NewBoardEngine(testConfig("rpi-1"), newFakeResources(4000, 4096), exec1)
	eng2 := NewBoardEngine(testConfig("rpi-2"), newFakeResources(4000, 4096, "nginx:alpine"), exec2)

	go eng1.Run(ctx)
	go eng2.Run(ctx)
	bus.attach(ctx, eng1)
	bus.attach(ctx, eng2)

	time.Sleep(40 * time.Millisecond)
	if cnt := bus.eventCount(); cnt != 0 {
		t.Fatalf("expected 0 idle messages on bus, got %d", cnt)
	}

	res, err := eng1.SubmitTask(ctx, protocol.TaskCFP{
		TaskID:      "warm-1",
		Image:       "nginx:alpine",
		Command:     []string{"true"},
		MinCPUMilli: 500,
		MinMemMiB:   128,
	})
	if err != nil {
		t.Fatalf("SubmitTask failed: %v", err)
	}
	if res.ClusterID != "rpi-2" || res.Status != protocol.TaskStatusSucceeded {
		t.Fatalf("expected rpi-2 to win warm-start task and succeed, got %+v", res)
	}
}

func TestBurstPiggybackingAndNoFalseClaimTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	bus := newFakeBus()
	var concurrentMu sync.Mutex
	concurrentByTask := make(map[string]int)
	maxConcurrentByTask := make(map[string]int)

	makeExec := func(cid string) *fakeExecutor {
		return newFakeExecutor(cid, func(_ context.Context, task protocol.TaskCFP) (string, int64) {
			concurrentMu.Lock()
			concurrentByTask[task.TaskID]++
			if concurrentByTask[task.TaskID] > maxConcurrentByTask[task.TaskID] {
				maxConcurrentByTask[task.TaskID] = concurrentByTask[task.TaskID]
			}
			concurrentMu.Unlock()

			time.Sleep(110 * time.Millisecond)

			concurrentMu.Lock()
			concurrentByTask[task.TaskID]--
			concurrentMu.Unlock()
			return protocol.TaskStatusSucceeded, 110
		})
	}

	exec1 := makeExec("rpi-1")
	exec2 := makeExec("rpi-2")

	// rpi-1 has cached image and fits multiple 500m tasks; ClaimTimeout=75ms < 5*ClaimWindow,
	// verifying TopBidderSince liveness refresh prevents false timeouts during burst draining.
	cfg1 := testConfig("rpi-1")
	cfg1.ClaimTimeout = 75 * time.Millisecond
	cfg1.QueueTimeout = 5 * time.Second
	cfg2 := testConfig("rpi-2")
	cfg2.ClaimTimeout = 75 * time.Millisecond
	cfg2.QueueTimeout = 5 * time.Second

	eng1 := NewBoardEngine(cfg1, newFakeResources(4000, 4096, "busybox:latest"), exec1)
	eng2 := NewBoardEngine(cfg2, newFakeResources(4000, 4096), exec2)

	go eng1.Run(ctx)
	go eng2.Run(ctx)
	bus.attach(ctx, eng1)
	bus.attach(ctx, eng2)

	const totalTasks = 10
	var wg sync.WaitGroup
	errs := make([]error, totalTasks)
	results := make([]*protocol.TaskResult, totalTasks)

	for i := 0; i < totalTasks; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = eng1.SubmitTask(ctx, protocol.TaskCFP{
				TaskID:      fmt.Sprintf("burst-%d", idx),
				Image:       "busybox:latest",
				Command:     []string{"true"},
				MinCPUMilli: 1600,
				MinMemMiB:   256,
			})
		}(i)
	}
	wg.Wait()

	for i := 0; i < totalTasks; i++ {
		if errs[i] != nil {
			t.Fatalf("burst task %d failed: %v", i, errs[i])
		}
		if results[i].Status != protocol.TaskStatusSucceeded {
			t.Fatalf("burst task %d unexpected status: %+v", i, results[i])
		}
		tid := fmt.Sprintf("burst-%d", i)
		if maxConcurrentByTask[tid] != 1 {
			t.Fatalf("task %s had maxConcurrent=%d, expected 1", tid, maxConcurrentByTask[tid])
		}
	}

	if exec1.totalRuns == 0 || exec2.totalRuns == 0 {
		t.Fatalf("expected load balancing across both clusters, got rpi-1=%d rpi-2=%d", exec1.totalRuns, exec2.totalRuns)
	}
}

func TestTaskTakenCollisionReversedOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bus := newFakeBus()
	// Delay BID_UPDATE between peers beyond BiddingWindow so both emit TASK_TAKEN,
	// and reverse TASK_TAKEN delivery so each sees its own claim first.
	bus.reverseClaim = true
	bus.deliverHook = func(sender, recipient string, ev protocol.BoardEvent) time.Duration {
		if ev.Type == protocol.EventBidUpdate && sender != recipient {
			return 120 * time.Millisecond
		}
		if ev.Type == protocol.EventTaskTaken && sender != recipient {
			return 10 * time.Millisecond
		}
		return 0
	}

	exec1 := newFakeExecutor("rpi-1", nil)
	exec2 := newFakeExecutor("rpi-2", nil)

	eng1 := NewBoardEngine(testConfig("rpi-1"), newFakeResources(4000, 4096), exec1)
	eng2 := NewBoardEngine(testConfig("rpi-2"), newFakeResources(4000, 4096, "nginx:alpine"), exec2)

	go eng1.Run(ctx)
	go eng2.Run(ctx)
	bus.attach(ctx, eng1)
	bus.attach(ctx, eng2)

	res, err := eng1.SubmitTask(ctx, protocol.TaskCFP{
		TaskID:      "collide-1",
		Image:       "nginx:alpine",
		Command:     []string{"true"},
		MinCPUMilli: 1000,
		MinMemMiB:   256,
	})
	if err != nil {
		t.Fatalf("SubmitTask failed: %v", err)
	}
	if res.ClusterID != "rpi-2" {
		t.Fatalf("expected rpi-2 (higher score) to win collision, got %s", res.ClusterID)
	}

	time.Sleep(30 * time.Millisecond)
	if exec1.totalRuns != 0 || exec2.totalRuns != 1 {
		t.Fatalf("expected exactly 1 execution on rpi-2, got rpi-1=%d rpi-2=%d", exec1.totalRuns, exec2.totalRuns)
	}
	if eng1.reservations.Has("collide-1") {
		t.Fatalf("loser rpi-1 leaked reservation for collide-1")
	}
}

func TestDisconnectOfflinePodAndReconnectReset(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bus := newFakeBus()
	podStarted := make(chan struct{}, 1)
	allowFinish := make(chan struct{})

	exec1 := newFakeExecutor("rpi-1", nil)
	exec2 := newFakeExecutor("rpi-2", func(_ context.Context, _ protocol.TaskCFP) (string, int64) {
		select {
		case podStarted <- struct{}{}:
		default:
		}
		<-allowFinish
		return protocol.TaskStatusSucceeded, 30
	})

	eng1 := NewBoardEngine(testConfig("rpi-1"), newFakeResources(4000, 4096), exec1)
	eng2 := NewBoardEngine(testConfig("rpi-2"), newFakeResources(4000, 4096, "nginx:alpine"), exec2)

	go eng1.Run(ctx)
	go eng2.Run(ctx)
	bus.attach(ctx, eng1)
	bus.attach(ctx, eng2)

	type submitOutcome struct {
		res *protocol.TaskResult
		err error
	}
	doneCh := make(chan submitOutcome, 1)
	go func() {
		res, err := eng1.SubmitTask(ctx, protocol.TaskCFP{
			TaskID:      "offline-1",
			Image:       "nginx:alpine",
			Command:     []string{"true"},
			MinCPUMilli: 1000,
			MinMemMiB:   256,
		})
		doneCh <- submitOutcome{res: res, err: err}
	}()

	<-podStarted
	bus.disconnect("rpi-2")
	close(allowFinish)

	// Wait until offline pod completes and is buffered in OfflineOutbox.
	deadline := time.Now().Add(1 * time.Second)
	for eng2.reservations.Has("offline-1") && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if eng2.reservations.Has("offline-1") {
		t.Fatalf("expected rpi-2 to release reservation after offline Pod finished")
	}

	bus.reconnect("rpi-2")

	out := <-doneCh
	if out.err != nil {
		t.Fatalf("expected SubmitTask on rpi-1 to succeed after rpi-2 reconnected, got %v", out.err)
	}
	if out.res.ClusterID != "rpi-2" {
		t.Fatalf("expected rpi-2 result, got %+v", out.res)
	}

	// Verify rpi-2 SeqNo was NOT reset to 0 and rpi-1 accepts rpi-2's bids in the next fresh auction.
	res2, err := eng1.SubmitTask(ctx, protocol.TaskCFP{
		TaskID:      "after-reconnect-2",
		Image:       "nginx:alpine",
		Command:     []string{"true"},
		MinCPUMilli: 1000,
		MinMemMiB:   256,
	})
	if err != nil {
		t.Fatalf("second SubmitTask after reconnect failed: %v", err)
	}
	if res2.ClusterID != "rpi-2" {
		t.Fatalf("expected rpi-2 to win fresh auction after reconnect reset, got %s", res2.ClusterID)
	}
}

func TestDisconnectMidClaimingReleasesLockAndWakesWaiter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bus := newFakeBus()
	eng1 := NewBoardEngine(testConfig("rpi-1"), newFakeResources(4000, 4096), newFakeExecutor("rpi-1", nil))
	go eng1.Run(ctx)
	bus.attach(ctx, eng1)

	var disconnectOnce sync.Once
	bus.deliverHook = func(_, _ string, ev protocol.BoardEvent) time.Duration {
		if ev.Type == protocol.EventTaskTaken {
			disconnectOnce.Do(func() {
				go bus.disconnect("rpi-1")
			})
			return 40 * time.Millisecond
		}
		return 0
	}

	_, err := eng1.SubmitTask(ctx, protocol.TaskCFP{
		TaskID:      "mid-claim",
		Image:       "busybox:latest",
		Command:     []string{"true"},
		MinCPUMilli: 500,
		MinMemMiB:   128,
	})
	if !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("expected ErrConnectionLost on disconnect, got %v", err)
	}

	time.Sleep(30 * time.Millisecond)
	if eng1.reservations.Has("mid-claim") {
		t.Fatalf("expected reservation to be released when disconnected mid-claim")
	}

	bus.deliverHook = nil
	bus.reconnect("rpi-1")

	res, err := eng1.SubmitTask(ctx, protocol.TaskCFP{
		TaskID:      "after-mid-claim",
		Image:       "busybox:latest",
		Command:     []string{"true"},
		MinCPUMilli: 500,
		MinMemMiB:   128,
	})
	if err != nil {
		t.Fatalf("expected agent to recover and accept new tasks after reconnect, got %v", err)
	}
	if res.Status != protocol.TaskStatusSucceeded {
		t.Fatalf("unexpected status: %+v", res)
	}
}

func TestLeaseExpirationReauctionAndMaxAttemptsTimeout(t *testing.T) {
	t.Run("ReauctionSucceedsWhenLeaseExceedsQueueTimeout", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		bus := newFakeBus()
		cfg := func(cid string) Config {
			c := testConfig(cid)
			c.BiddingWindow = 25 * time.Millisecond
			c.ClaimWindow = 20 * time.Millisecond
			c.QueueTimeout = 70 * time.Millisecond
			c.ExecutionTimeout = 80 * time.Millisecond
			c.LeaseGrace = 20 * time.Millisecond // LeaseDeadline = 100ms > QueueTimeout (70ms)
			c.MaxAttempts = 3
			return c
		}

		// rpi-2 stalls in Attempt 1 and disconnects; rpi-1 must reopen Attempt 2 and succeed.
		stalled := make(chan struct{})
		exec2 := newFakeExecutor("rpi-2", func(ctx context.Context, _ protocol.TaskCFP) (string, int64) {
			close(stalled)
			bus.disconnect("rpi-2")
			<-ctx.Done()
			return protocol.TaskStatusTimeout, 0
		})
		exec2.timeout = 80 * time.Millisecond
		exec1 := newFakeExecutor("rpi-1", nil)

		eng1 := NewBoardEngine(cfg("rpi-1"), newFakeResources(4000, 4096), exec1)
		eng2 := NewBoardEngine(cfg("rpi-2"), newFakeResources(4000, 4096, "nginx:alpine"), exec2)

		go eng1.Run(ctx)
		go eng2.Run(ctx)
		bus.attach(ctx, eng1)
		bus.attach(ctx, eng2)

		res, err := eng1.SubmitTask(ctx, protocol.TaskCFP{
			TaskID:      "lease-reauction",
			Image:       "nginx:alpine",
			Command:     []string{"true"},
			MinCPUMilli: 500,
			MinMemMiB:   128,
		})
		if err != nil {
			t.Fatalf("expected re-auction after lease expiration to succeed, got %v", err)
		}
		if res.ClusterID != "rpi-1" || res.Status != protocol.TaskStatusSucceeded {
			t.Fatalf("expected rpi-1 to succeed in Attempt 2, got %+v", res)
		}
		<-stalled
	})

	t.Run("MaxAttemptsReachedReturnsLeaseTimeout", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		bus := newFakeBus()
		cfg := func(cid string) Config {
			c := testConfig(cid)
			c.BiddingWindow = 25 * time.Millisecond
			c.ClaimWindow = 20 * time.Millisecond
			c.QueueTimeout = 40 * time.Millisecond
			c.ExecutionTimeout = 45 * time.Millisecond
			c.LeaseGrace = 15 * time.Millisecond
			c.MaxAttempts = 2
			return c
		}

		var attemptCounter atomic.Int32
		stallExec := func(cid string) *fakeExecutor {
			ex := newFakeExecutor(cid, func(ctx context.Context, _ protocol.TaskCFP) (string, int64) {
				attemptCounter.Add(1)
				bus.disconnect(cid)
				<-ctx.Done()
				return protocol.TaskStatusTimeout, 0
			})
			ex.timeout = 45 * time.Millisecond
			return ex
		}

		cfg1 := cfg("rpi-1")
		cfg1.AllowLocalExecution = false

		eng1 := NewBoardEngine(cfg1, newFakeResources(4000, 4096), newFakeExecutor("rpi-1", nil))
		eng2 := NewBoardEngine(cfg("rpi-2"), newFakeResources(4000, 4096, "nginx:alpine"), stallExec("rpi-2"))
		eng3 := NewBoardEngine(cfg("rpi-3"), newFakeResources(4000, 4096), stallExec("rpi-3"))

		go eng1.Run(ctx)
		go eng2.Run(ctx)
		go eng3.Run(ctx)
		bus.attach(ctx, eng1)
		bus.attach(ctx, eng2)
		bus.attach(ctx, eng3)

		_, err := eng1.SubmitTask(ctx, protocol.TaskCFP{
			TaskID:      "lease-max-attempts",
			Image:       "nginx:alpine",
			Command:     []string{"true"},
			MinCPUMilli: 500,
			MinMemMiB:   128,
		})
		if !errors.Is(err, ErrLeaseTimeout) {
			t.Fatalf("expected ErrLeaseTimeout after MaxAttempts, got %v", err)
		}
		if got := attemptCounter.Load(); got != 2 {
			t.Fatalf("expected 2 execution attempts before timeout, got %d", got)
		}
	})
}

func TestQueueTimeoutTaskExpiredAndTombstoneGC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bus := newFakeBus()
	cfg1 := testConfig("rpi-1")
	cfg1.QueueTimeout = 60 * time.Millisecond
	cfg1.TombstoneTTL = 70 * time.Millisecond

	cfg2 := testConfig("rpi-2")
	cfg2.QueueTimeout = 60 * time.Millisecond
	cfg2.TombstoneTTL = 70 * time.Millisecond

	eng1 := NewBoardEngine(cfg1, newFakeResources(4000, 4096), newFakeExecutor("rpi-1", nil))
	eng2 := NewBoardEngine(cfg2, newFakeResources(4000, 4096), newFakeExecutor("rpi-2", nil))

	go eng1.Run(ctx)
	go eng2.Run(ctx)
	bus.attach(ctx, eng1)
	bus.attach(ctx, eng2)

	_, err := eng1.SubmitTask(ctx, protocol.TaskCFP{
		TaskID:      "too-big",
		Image:       "busybox:latest",
		Command:     []string{"true"},
		MinCPUMilli: 999000,
		MinMemMiB:   128,
	})
	if !errors.Is(err, ErrQueueTimeout) {
		t.Fatalf("expected ErrQueueTimeout, got %v", err)
	}

	// Wait beyond TombstoneTTL so GC prunes the tombstone and allows re-submitting the same TaskID.
	time.Sleep(110 * time.Millisecond)

	res, err := eng1.SubmitTask(ctx, protocol.TaskCFP{
		TaskID:      "too-big",
		Image:       "busybox:latest",
		Command:     []string{"true"},
		MinCPUMilli: 500,
		MinMemMiB:   128,
	})
	if err != nil {
		t.Fatalf("expected TaskID to be reusable after TombstoneTTL GC, got %v", err)
	}
	if res.Status != protocol.TaskStatusSucceeded {
		t.Fatalf("unexpected status: %+v", res)
	}
}

func TestAllowLocalExecutionFalseOffloadsTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bus := newFakeBus()
	cfg1 := testConfig("rpi-1")
	cfg1.AllowLocalExecution = false

	exec1 := newFakeExecutor("rpi-1", nil)
	exec2 := newFakeExecutor("rpi-2", nil)

	// Give rpi-1 strictly more resources and cached image so it would win if allowed.
	eng1 := NewBoardEngine(cfg1, newFakeResources(8000, 8192, "nginx:alpine"), exec1)
	eng2 := NewBoardEngine(testConfig("rpi-2"), newFakeResources(2000, 2048), exec2)

	go eng1.Run(ctx)
	go eng2.Run(ctx)
	bus.attach(ctx, eng1)
	bus.attach(ctx, eng2)

	res, err := eng1.SubmitTask(ctx, protocol.TaskCFP{
		TaskID:      "offload-only",
		Image:       "nginx:alpine",
		Command:     []string{"true"},
		MinCPUMilli: 500,
		MinMemMiB:   128,
	})
	if err != nil {
		t.Fatalf("SubmitTask failed: %v", err)
	}
	if res.ClusterID != "rpi-2" {
		t.Fatalf("expected task to offload to rpi-2, got %s", res.ClusterID)
	}
	if exec1.totalRuns != 0 || exec2.totalRuns != 1 {
		t.Fatalf("expected exec1=0 exec2=1, got exec1=%d exec2=%d", exec1.totalRuns, exec2.totalRuns)
	}
}

func TestLateOfflineOutboxFlushedOnTick(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	eng := NewBoardEngine(testConfig("rpi-1"), newFakeResources(4000, 4096), newFakeExecutor("rpi-1", nil))
	go eng.Run(ctx)

	eng.NotifyConnected()
	time.Sleep(15 * time.Millisecond)

	// Simulate publisherLoop buffering a critical event AFTER NotifyConnected already ran.
	eng.BufferOffline(protocol.BoardEvent{
		EventID:         "rpi-1-late",
		Type:            protocol.EventTaskCompleted,
		SenderClusterID: "rpi-1",
		SeqNo:           999,
		TaskID:          "late-task",
		Attempt:         1,
		Result:          &protocol.TaskResult{TaskID: "late-task", ClusterID: "rpi-1", Status: protocol.TaskStatusSucceeded},
		UpdatedBids:     map[string]protocol.BidUpdate{"stale": {Attempt: 1, Score: 100}},
	})

	select {
	case msg := <-eng.Outbox():
		if msg.Event.TaskID != "late-task" || msg.Event.UpdatedBids != nil {
			t.Fatalf("expected late-task with nil UpdatedBids to flush on tick, got %+v", msg.Event)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("timed out waiting for late OfflineOutbox flush on onTick")
	}
}

func TestNotifyResetBeforeFreshTaskSubmitPreservedOnConnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	eng := NewBoardEngine(testConfig("rpi-2"), newFakeResources(4000, 4096), newFakeExecutor("rpi-2", nil))
	go eng.Run(ctx)

	eng.NotifyConnected()
	eng.NotifyDisconnected()

	// Simulate onConnect sequence: NotifyReset -> incoming TASK_SUBMIT from new subscription -> NotifyConnected.
	eng.NotifyReset()
	eng.EnqueueMQTTEvent(protocol.BoardEvent{
		EventID:         "rpi-1-10",
		Type:            protocol.EventTaskSubmit,
		SenderClusterID: "rpi-1",
		SeqNo:           10,
		SubmittedAtNano: time.Now().UnixNano(),
		QueueTTLMs:      2000,
		Task: &protocol.TaskCFP{
			TaskID:      "fresh-during-onconnect",
			Image:       "busybox:latest",
			Command:     []string{"true"},
			MinCPUMilli: 500,
			MinMemMiB:   128,
		},
	})
	eng.NotifyConnected()

	select {
	case msg := <-eng.Outbox():
		if msg.Event.Type != protocol.EventBidUpdate {
			t.Fatalf("expected BID_UPDATE for fresh-during-onconnect, got %+v", msg.Event)
		}
		if _, ok := msg.Event.UpdatedBids["fresh-during-onconnect"]; !ok {
			t.Fatalf("expected bid for fresh-during-onconnect, got %+v", msg.Event.UpdatedBids)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("expected fresh task received between NotifyReset and NotifyConnected not to be wiped")
	}
}

func TestHigherAttemptTaskTakenOverridesClaiming(t *testing.T) {
	eng := NewBoardEngine(testConfig("rpi-1"), newFakeResources(4000, 4096), newFakeExecutor("rpi-1", nil))
	now := time.Now()

	eng.handleTaskSubmitEvent(protocol.BoardEvent{
		Type:            protocol.EventTaskSubmit,
		SenderClusterID: "rpi-1",
		SeqNo:           1,
		SubmittedAtNano: now.UnixNano(),
		QueueTTLMs:      2000,
		Task: &protocol.TaskCFP{
			TaskID:      "attempt-override",
			Image:       "busybox:latest",
			Command:     []string{"true"},
			MinCPUMilli: 500,
			MinMemMiB:   128,
		},
	}, now)

	// Enter CLAIMING in Attempt 1 with a high score=900 and active local claim.
	eng.reservations.Reserve(eng.tasks["attempt-override"].Task)
	eng.activeClaimTaskID = "attempt-override"
	eng.handleTaskTakenEvent(protocol.BoardEvent{
		Type:             protocol.EventTaskTaken,
		SenderClusterID:  "rpi-1",
		SeqNo:            2,
		TaskID:           "attempt-override",
		Attempt:          1,
		ClaimScore:       900,
		ClaimImageCached: true,
	}, now)

	// Receive Attempt 2 TASK_TAKEN with lower score=300 from rpi-2 while still in CLAIMING(1).
	eng.handleTaskTakenEvent(protocol.BoardEvent{
		Type:            protocol.EventTaskTaken,
		SenderClusterID: "rpi-2",
		SeqNo:           3,
		TaskID:          "attempt-override",
		Attempt:         2,
		ClaimScore:      300,
	}, now.Add(5*time.Millisecond))

	entry := eng.tasks["attempt-override"]
	if entry.Attempt != 2 || entry.State != protocol.TaskStateClaiming {
		t.Fatalf("expected Attempt=2 State=CLAIMING, got Attempt=%d State=%s", entry.Attempt, entry.State)
	}
	if entry.BestClaim.ClusterID != "rpi-2" || entry.BestClaim.Score != 300 {
		t.Fatalf("expected Attempt 2 claim from rpi-2 to override Attempt 1 BestClaim, got %+v", entry.BestClaim)
	}
	if eng.activeClaimTaskID != "" || eng.reservations.Has("attempt-override") {
		t.Fatalf("expected stale Attempt 1 active claim and reservation to be aborted")
	}
}
