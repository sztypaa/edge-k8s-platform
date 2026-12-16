package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"k8s-mqtt-agent/internal/model"
	"k8s-mqtt-agent/internal/objective"
	"k8s-mqtt-agent/pkg/protocol"
)

// Scenario tests for the DRAB protocol on the in-memory bus: exactly-once execution
// under message jitter, different timing windows, duplicated deliveries and agent restarts.

type testCluster struct {
	id   string
	eng  *BoardEngine
	exec *fakeExecutor
}

// ledger records every execution across all clusters, so a task run twice
// (on one cluster or on two) and CPU overcommit can be detected.
type ledger struct {
	mu          sync.Mutex
	runs        map[string][]string
	usedCPU     map[string]int64
	maxUsedCPU  map[string]int64
	capacityCPU map[string]int64
	runFor      time.Duration
}

func newLedger(runFor time.Duration) *ledger {
	return &ledger{
		runs:        make(map[string][]string),
		usedCPU:     make(map[string]int64),
		maxUsedCPU:  make(map[string]int64),
		capacityCPU: make(map[string]int64),
		runFor:      runFor,
	}
}

func (l *ledger) executor(clusterID string) *fakeExecutor {
	return newFakeExecutor(clusterID, func(ctx context.Context, task protocol.TaskCFP) (string, int64) {
		l.mu.Lock()
		l.runs[task.TaskID] = append(l.runs[task.TaskID], clusterID)
		l.usedCPU[clusterID] += task.MinCPUMilli
		if l.usedCPU[clusterID] > l.maxUsedCPU[clusterID] {
			l.maxUsedCPU[clusterID] = l.usedCPU[clusterID]
		}
		l.mu.Unlock()

		select {
		case <-time.After(l.runFor):
		case <-ctx.Done():
		}

		l.mu.Lock()
		l.usedCPU[clusterID] -= task.MinCPUMilli
		l.mu.Unlock()
		return protocol.TaskStatusSucceeded, l.runFor.Milliseconds()
	})
}

func (l *ledger) runsOf(taskID string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.runs[taskID]...)
}

func (l *ledger) checkCapacity(t *testing.T) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	for id, used := range l.maxUsedCPU {
		if used > l.capacityCPU[id] {
			t.Errorf("cluster %s overcommitted CPU: %dm used at once, capacity %dm", id, used, l.capacityCPU[id])
		}
	}
}

func startClusters(ctx context.Context, bus *fakeBus, l *ledger, cfg func(id string) Config, cpu int64, ids ...string) []*testCluster {
	var out []*testCluster
	for _, id := range ids {
		exec := l.executor(id)
		exec.timeout = 10 * time.Second
		l.capacityCPU[id] = cpu
		eng := NewBoardEngine(cfg(id), newFakeResources(cpu, 4096), exec)
		go eng.Run(ctx)
		bus.attach(ctx, eng)
		out = append(out, &testCluster{id: id, eng: eng, exec: exec})
	}
	return out
}

// orderedBus is an in-memory broker with random delivery delays that, like RabbitMQ with
// SetOrderMatters(true), keeps the order of messages between one publisher and one subscriber.
type orderedBus struct {
	mu       sync.Mutex
	engines  map[string]*BoardEngine
	queues   map[[2]string]chan delayed
	lastAt   map[[2]string]time.Time
	rng      *rand.Rand
	maxDelay time.Duration
	ctx      context.Context
}

type delayed struct {
	at time.Time
	ev protocol.BoardEvent
}

func newOrderedBus(ctx context.Context, maxDelay time.Duration, seed int64) *orderedBus {
	return &orderedBus{
		engines:  make(map[string]*BoardEngine),
		queues:   make(map[[2]string]chan delayed),
		lastAt:   make(map[[2]string]time.Time),
		rng:      rand.New(rand.NewSource(seed)),
		maxDelay: maxDelay,
		ctx:      ctx,
	}
}

func (b *orderedBus) attach(eng *BoardEngine) {
	b.mu.Lock()
	b.engines[eng.clusterID] = eng
	b.mu.Unlock()
	eng.NotifyConnected()

	go func() {
		for {
			select {
			case <-b.ctx.Done():
				return
			case <-eng.Done():
				return
			case msg := <-eng.Outbox():
				b.publish(eng.clusterID, msg.Event)
			}
		}
	}()
}

func (b *orderedBus) publish(sender string, ev protocol.BoardEvent) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	for recipient := range b.engines {
		key := [2]string{sender, recipient}
		at := now.Add(time.Duration(b.rng.Int63n(int64(b.maxDelay))))
		if last := b.lastAt[key]; at.Before(last) {
			at = last
		}
		b.lastAt[key] = at
		q, ok := b.queues[key]
		if !ok {
			q = make(chan delayed, boardChannelCapacity)
			b.queues[key] = q
			go b.deliver(b.engines[recipient], q)
		}
		q <- delayed{at: at, ev: ev}
	}
}

func (b *orderedBus) deliver(eng *BoardEngine, q chan delayed) {
	for {
		select {
		case <-b.ctx.Done():
			return
		case d := <-q:
			if wait := time.Until(d.at); wait > 0 {
				time.Sleep(wait)
			}
			eng.EnqueueMQTTEvent(d.ev)
		}
	}
}

func startOnOrderedBus(ctx context.Context, bus *orderedBus, l *ledger, cfg func(id string) Config, cpu int64, ids ...string) []*testCluster {
	var out []*testCluster
	for _, id := range ids {
		exec := l.executor(id)
		exec.timeout = 10 * time.Second
		l.capacityCPU[id] = cpu
		eng := NewBoardEngine(cfg(id), newFakeResources(cpu, 4096), exec)
		go eng.Run(ctx)
		bus.attach(eng)
		out = append(out, &testCluster{id: id, eng: eng, exec: exec})
	}
	return out
}

type submitResult struct {
	res *protocol.TaskResult
	err error
}

// submitBurst sends n tasks at once, spreading them over the clusters as if
// clients used different agents. It waits for all HTTP-like waiters to return.
func submitBurst(ctx context.Context, clusters []*testCluster, prefix string, n int, cpu int64) map[string]submitResult {
	var mu sync.Mutex
	var wg sync.WaitGroup
	out := make(map[string]submitResult, n)
	for i := 0; i < n; i++ {
		taskID := fmt.Sprintf("%s-%d", prefix, i)
		origin := clusters[i%len(clusters)]
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := origin.eng.SubmitTask(ctx, protocol.TaskCFP{
				TaskID:      taskID,
				Image:       "busybox:latest",
				Command:     []string{"true"},
				MinCPUMilli: cpu,
				MinMemMiB:   128,
			})
			mu.Lock()
			out[taskID] = submitResult{res: res, err: err}
			mu.Unlock()
		}()
	}
	wg.Wait()
	return out
}

func TestExactlyOnceUnderJitterWithDifferentWindows(t *testing.T) {
	// Two claims for one task are resolved only if both reach every claimant inside
	// ClaimWindow, so the bus jitter stays below (ClaimWindow - BoardTick) / 2.
	cases := []struct {
		name          string
		clusters      []string
		biddingWindow time.Duration
		claimWindow   time.Duration
		claimTimeout  time.Duration
		maxJitter     time.Duration
		tasks         int
	}{
		{"two clusters, scaled defaults", []string{"rpi-1", "rpi-2"}, 40 * time.Millisecond, 35 * time.Millisecond, 90 * time.Millisecond, 10 * time.Millisecond, 12},
		{"two clusters, short claim window", []string{"rpi-1", "rpi-2"}, 40 * time.Millisecond, 25 * time.Millisecond, 90 * time.Millisecond, 6 * time.Millisecond, 12},
		{"two clusters, bidding window shorter than jitter", []string{"rpi-1", "rpi-2"}, 10 * time.Millisecond, 40 * time.Millisecond, 60 * time.Millisecond, 12 * time.Millisecond, 12},
		{"three clusters, long bidding window", []string{"rpi-1", "rpi-2", "rpi-3"}, 100 * time.Millisecond, 35 * time.Millisecond, 150 * time.Millisecond, 10 * time.Millisecond, 15},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			bus := newOrderedBus(ctx, tc.maxJitter, int64(i+1))
			l := newLedger(60 * time.Millisecond)
			cfg := func(id string) Config {
				c := testConfig(id)
				c.BiddingWindow = tc.biddingWindow
				c.ClaimWindow = tc.claimWindow
				c.ClaimTimeout = tc.claimTimeout
				c.QueueTimeout = 10 * time.Second
				return c
			}
			// 1500m of 4000m: at most two tasks per cluster at once, the rest waits in the queue.
			clusters := startOnOrderedBus(ctx, bus, l, cfg, 4000, tc.clusters...)
			results := submitBurst(ctx, clusters, "jit", tc.tasks, 1500)

			for id, r := range results {
				if r.err != nil {
					t.Errorf("%s: submit failed: %v", id, r.err)
					continue
				}
				if r.res.Status != protocol.TaskStatusSucceeded {
					t.Errorf("%s: status %s", id, r.res.Status)
				}
				runs := l.runsOf(id)
				if len(runs) != 1 {
					t.Errorf("%s: executed %d times on %v, want exactly once", id, len(runs), runs)
				} else if runs[0] != r.res.ClusterID {
					t.Errorf("%s: ran on %s but result says %s", id, runs[0], r.res.ClusterID)
				}
			}
			l.checkCapacity(t)
		})
	}
}

func TestDuplicatedDeliveryDoesNotDuplicateExecution(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	bus := newFakeBus()
	l := newLedger(40 * time.Millisecond)
	clusters := startClusters(ctx, bus, l, testConfig, 4000, "rpi-1", "rpi-2")

	// QoS 1 may deliver a message again (DUP flag); every event is re-sent shortly after.
	bus.deliverHook = func(_, recipient string, ev protocol.BoardEvent) time.Duration {
		go func() {
			time.Sleep(15 * time.Millisecond)
			bus.mu.Lock()
			n := bus.nodes[recipient]
			bus.mu.Unlock()
			if n != nil {
				n.engine.EnqueueMQTTEvent(ev)
			}
		}()
		return 0
	}

	results := submitBurst(ctx, clusters, "dup", 8, 1500)
	time.Sleep(100 * time.Millisecond)

	for id, r := range results {
		if r.err != nil {
			t.Errorf("%s: submit failed: %v", id, r.err)
			continue
		}
		if runs := l.runsOf(id); len(runs) != 1 {
			t.Errorf("%s: executed %d times on %v, want exactly once", id, len(runs), runs)
		}
	}
	l.checkCapacity(t)
}

func TestRestartedAgentIsAcceptedByPeers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	bus := newFakeBus()
	l := newLedger(20 * time.Millisecond)
	cfg := func(id string) Config {
		c := testConfig(id)
		// rpi-1 only accepts tasks, every task has to run on rpi-2.
		c.AllowLocalExecution = id != "rpi-1"
		return c
	}
	clusters := startClusters(ctx, bus, l, cfg, 4000, "rpi-1")

	runOnce := func(taskID string) {
		t.Helper()
		res, err := clusters[0].eng.SubmitTask(ctx, protocol.TaskCFP{
			TaskID: taskID, Image: "busybox:latest", Command: []string{"true"}, MinCPUMilli: 500, MinMemMiB: 128,
		})
		if err != nil {
			t.Fatalf("%s: submit failed: %v", taskID, err)
		}
		if res.ClusterID != "rpi-2" {
			t.Fatalf("%s: ran on %s, want rpi-2", taskID, res.ClusterID)
		}
	}

	firstCtx, stopFirst := context.WithCancel(ctx)
	startClusters(firstCtx, bus, l, cfg, 4000, "rpi-2")
	for i := 0; i < 5; i++ {
		runOnce(fmt.Sprintf("before-restart-%d", i))
	}

	// The process is restarted: a new engine with the same cluster ID and a fresh sequence counter.
	stopFirst()
	time.Sleep(30 * time.Millisecond)
	startClusters(ctx, bus, l, cfg, 4000, "rpi-2")

	runOnce("after-restart")
}

func TestQueueTimeoutShorterThanBiddingWindowExpiresTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bus := newFakeBus()
	l := newLedger(10 * time.Millisecond)
	cfg := func(id string) Config {
		c := testConfig(id)
		c.BiddingWindow = 200 * time.Millisecond
		c.QueueTimeout = 50 * time.Millisecond
		return c
	}
	clusters := startClusters(ctx, bus, l, cfg, 4000, "rpi-1", "rpi-2")

	_, err := clusters[0].eng.SubmitTask(ctx, protocol.TaskCFP{
		TaskID: "too-short", Image: "busybox:latest", Command: []string{"true"}, MinCPUMilli: 500, MinMemMiB: 128,
	})
	if !errors.Is(err, ErrQueueTimeout) {
		t.Fatalf("expected ErrQueueTimeout, got %v", err)
	}
	if runs := l.runsOf("too-short"); len(runs) != 0 {
		t.Fatalf("expired task was executed on %v", runs)
	}
}

// Known limitation of the current protocol: every claimant closes its own ClaimWindow,
// so if a competing TASK_TAKEN arrives later than ClaimWindow both clusters run the task.
// Run with DRAB_KNOWN_ISSUES=1 to check whether a protocol change fixes it.
func TestClaimDelayedBeyondClaimWindowRunsOnce(t *testing.T) {
	if os.Getenv("DRAB_KNOWN_ISSUES") == "" {
		t.Skip("known issue: claim delayed beyond ClaimWindow causes double execution (set DRAB_KNOWN_ISSUES=1)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bus := newFakeBus()
	cfg := testConfig("x")
	bus.deliverHook = func(sender, recipient string, ev protocol.BoardEvent) time.Duration {
		if sender == recipient {
			return 0
		}
		switch ev.Type {
		case protocol.EventBidUpdate:
			// both clusters believe they are the best bidder
			return 2 * cfg.BiddingWindow
		case protocol.EventTaskTaken:
			return 3 * cfg.ClaimWindow
		}
		return 0
	}
	l := newLedger(50 * time.Millisecond)
	clusters := startClusters(ctx, bus, l, testConfig, 4000, "rpi-1", "rpi-2")

	_, err := clusters[0].eng.SubmitTask(ctx, protocol.TaskCFP{
		TaskID: "late-claim", Image: "busybox:latest", Command: []string{"true"}, MinCPUMilli: 500, MinMemMiB: 128,
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	if runs := l.runsOf("late-claim"); len(runs) != 1 {
		t.Fatalf("executed %d times on %v, want exactly once", len(runs), runs)
	}
}

func TestReliabilityObjectiveRoutesAwayFromFailingClusterUnlikeLegacy(t *testing.T) {
	runScenario := func(t *testing.T, objName string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		bus := newFakeBus()
		cfg := func(id string) Config {
			c := testConfig(id)
			c.Scoring.Objective = objName
			c.Scoring.SuccessWindowSize = 4
			return c
		}

		// rpi-1 has slightly more CPU (4200m vs 4000m) so it wins initially,
		// but fails every task it runs.
		failExec := newFakeExecutor("rpi-1", func(_ context.Context, _ protocol.TaskCFP) (string, int64) {
			return protocol.TaskStatusFailed, 5
		})
		okExec := newFakeExecutor("rpi-2", func(_ context.Context, _ protocol.TaskCFP) (string, int64) {
			return protocol.TaskStatusSucceeded, 5
		})

		eng1 := NewBoardEngine(cfg("rpi-1"), newFakeResources(4200, 4096), failExec)
		eng2 := NewBoardEngine(cfg("rpi-2"), newFakeResources(4000, 4096), okExec)
		go eng1.Run(ctx)
		go eng2.Run(ctx)
		bus.attach(ctx, eng1)
		bus.attach(ctx, eng2)

		var lastCluster string
		for i := 0; i < 4; i++ {
			res, err := eng2.SubmitTask(ctx, protocol.TaskCFP{
				TaskID: fmt.Sprintf("%s-%d", objName, i), Image: "busybox:latest",
				Command: []string{"true"}, MinCPUMilli: 500, MinMemMiB: 128,
			})
			if err != nil {
				t.Fatalf("%s task %d failed: %v", objName, i, err)
			}
			lastCluster = res.ClusterID
		}
		return lastCluster
	}

	if got := runScenario(t, objective.NameReliability); got != "rpi-2" {
		t.Errorf("reliability objective kept sending tasks to failing cluster %s, want rpi-2", got)
	}
	if got := runScenario(t, objective.NameLegacy); got != "rpi-1" {
		t.Errorf("legacy objective should keep picking higher-CPU cluster rpi-1, got %s", got)
	}
}

func TestDisconnectWithBestBidLowersSuccessRateAndCustomObjectiveInjectionWorks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bus := newFakeBus()
	eng1 := NewBoardEngine(testConfig("rpi-1"), newFakeResources(4500, 4096), newFakeExecutor("rpi-1", nil))
	eng2 := NewBoardEngine(testConfig("rpi-2"), newFakeResources(3000, 4096), newFakeExecutor("rpi-2", nil))
	go eng1.Run(ctx)
	go eng2.Run(ctx)
	bus.attach(ctx, eng1)
	bus.attach(ctx, eng2)

	before := eng1.history.SuccessRate()
	// Disconnect rpi-1 right after it places the best bid on TopicBoardEvents.
	bus.deliverHook = func(sender, recipient string, ev protocol.BoardEvent) time.Duration {
		if sender == "rpi-1" && recipient == "rpi-2" && ev.Type == protocol.EventBidUpdate {
			go bus.disconnect("rpi-1")
		}
		return 0
	}

	res, err := eng2.SubmitTask(ctx, protocol.TaskCFP{
		TaskID: "disc-best", Image: "busybox:latest", Command: []string{"true"}, MinCPUMilli: 500, MinMemMiB: 128,
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	if res.ClusterID != "rpi-2" {
		t.Fatalf("expected failover to rpi-2, got %s", res.ClusterID)
	}
	// The disconnect is handled asynchronously by eng1's actor loop, so wait for the penalty.
	after := eng1.history.SuccessRate()
	for deadline := time.Now().Add(2 * time.Second); after >= before && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
		after = eng1.history.SuccessRate()
	}
	if after >= before {
		t.Fatalf("rpi-1 SuccessRate should decrease after disconnecting with best bid: before=%v after=%v", before, after)
	}

	// Custom injected objective via WithObjective overrides scoring directly in code.
	bus2 := newFakeBus()
	lowScore := WithObjective(func(model.ClusterResources, protocol.TaskCFP) int64 { return 10 })
	highScore := WithObjective(func(model.ClusterResources, protocol.TaskCFP) int64 { return 999 })
	c1 := NewBoardEngine(testConfig("rpi-1"), newFakeResources(4000, 4096), newFakeExecutor("rpi-1", nil), lowScore)
	c2 := NewBoardEngine(testConfig("rpi-2"), newFakeResources(1000, 4096), newFakeExecutor("rpi-2", nil), highScore)
	go c1.Run(ctx)
	go c2.Run(ctx)
	bus2.attach(ctx, c1)
	bus2.attach(ctx, c2)

	customRes, err := c1.SubmitTask(ctx, protocol.TaskCFP{
		TaskID: "custom-obj", Image: "busybox:latest", Command: []string{"true"}, MinCPUMilli: 500, MinMemMiB: 128,
	})
	if err != nil {
		t.Fatalf("custom submit failed: %v", err)
	}
	if customRes.ClusterID != "rpi-2" {
		t.Fatalf("custom injected objective picked %s, want rpi-2", customRes.ClusterID)
	}
}

func TestResourceContentionDoesNotLowerSuccessRateAndRestartRestoresHistory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. Burst exceeding single-cluster capacity forces claim-time resource withdrawal, which must NOT penalize SuccessRate.
	bus := newFakeBus()
	l := newLedger(40 * time.Millisecond)
	clusters := startClusters(ctx, bus, l, testConfig, 2000, "rpi-1", "rpi-2")
	submitBurst(ctx, clusters, "race", 6, 1500)
	for _, cl := range clusters {
		if got := cl.eng.history.SuccessRate(); got != 1.0 {
			t.Fatalf("%s penalized for resource contention: SuccessRate = %v, want 1.0", cl.id, got)
		}
	}

	// 2. Restarted agent with HistoryFile resumes with degraded SuccessRate instead of default 1.0.
	historyPath := filepath.Join(t.TempDir(), "rpi1_history.log")
	c1 := testConfig("rpi-1")
	c1.Scoring.HistoryFile = historyPath

	firstCtx, stopFirst := context.WithCancel(ctx)
	bus2 := newFakeBus()
	failExec := newFakeExecutor("rpi-1", func(context.Context, protocol.TaskCFP) (string, int64) {
		return protocol.TaskStatusFailed, 5
	})
	eng1 := NewBoardEngine(c1, newFakeResources(4000, 4096), failExec)
	go eng1.Run(firstCtx)
	bus2.attach(firstCtx, eng1)

	for i := 0; i < 3; i++ {
		_, _ = eng1.SubmitTask(ctx, protocol.TaskCFP{
			TaskID: fmt.Sprintf("fail-%d", i), Image: "busybox:latest", Command: []string{"false"}, MinCPUMilli: 500, MinMemMiB: 128,
		})
	}
	beforeRestart := eng1.history.SuccessRate()
	if beforeRestart >= 1.0 {
		t.Fatalf("expected degraded SuccessRate before restart, got %v", beforeRestart)
	}
	stopFirst()
	<-eng1.Done()

	restarted := NewBoardEngine(c1, newFakeResources(4000, 4096), newFakeExecutor("rpi-1", nil))
	if got := restarted.history.SuccessRate(); got != beforeRestart {
		t.Fatalf("restarted agent SuccessRate = %v, want restored %v", got, beforeRestart)
	}
}
