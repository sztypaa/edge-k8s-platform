package main

import (
	"context"
	"fmt"
	"log"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"k8s-mqtt-agent/internal/model"
	"k8s-mqtt-agent/internal/objective"
	"k8s-mqtt-agent/pkg/protocol"
)

const boardChannelCapacity = 4096

// BoardEngine is a single-threaded actor managing the local DRAB task board,
// auction bidding, collision resolution, lease monitoring, and HTTP waiters.
type BoardEngine struct {
	cfg          Config
	clusterID    string
	resources    ResourceProvider
	executor     PodExecutor
	reservations *model.ReservationTracker
	history      *model.ExecutionTracker
	objective    objective.Func

	seqNo    uint64
	knownSeq map[string]uint64

	tasks      map[string]*TaskEntry
	tombstones map[string]TombstoneEntry

	activeClaimTaskID string
	activeClaimSentAt time.Time
	runningPods       map[string]runningPodInfo
	mqttConnected     bool
	needsReset        bool
	runCtx            context.Context

	inbox  chan any
	outbox chan OutgoingMessage
	done   chan struct{}

	stopOnce sync.Once

	waitersMu sync.Mutex
	waiters   map[string]chan httpWaiter

	offlineMu     sync.Mutex
	offlineOutbox []protocol.BoardEvent
	offlineCount  atomic.Int32
}

// NewBoardEngine constructs a BoardEngine actor with isolated inbox and outbox channels.
func NewBoardEngine(cfg Config, resources ResourceProvider, executor PodExecutor, opts ...Option) *BoardEngine {
	cfg = cfg.withDefaults()
	scoring := cfg.Scoring
	eng := &BoardEngine{
		cfg:          cfg,
		clusterID:    cfg.ClusterID,
		resources:    resources,
		executor:     executor,
		reservations: model.NewReservationTracker(),
		history:      model.NewExecutionTracker(scoring.SuccessWindowSize, scoring.LaplaceAlpha, scoring.LaplaceBeta, scoring.HistoryFile),
		objective:    objective.Resolve(scoring.Objective, scoring.Params()),
		seqNo:        uint64(time.Now().UnixNano()),
		knownSeq:     make(map[string]uint64),
		tasks:        make(map[string]*TaskEntry),
		tombstones:   make(map[string]TombstoneEntry),
		runningPods:  make(map[string]runningPodInfo),
		inbox:        make(chan any, boardChannelCapacity),
		outbox:       make(chan OutgoingMessage, boardChannelCapacity),
		done:         make(chan struct{}),
		waiters:      make(map[string]chan httpWaiter),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(eng)
		}
	}
	return eng
}

func (b *BoardEngine) scoreTask(res model.ClusterResources, task protocol.TaskCFP) int64 {
	res.SuccessRate = b.history.SuccessRate()
	res.LinkQuality = b.cfg.LinkQuality
	return b.objective(res, task)
}

// Outbox returns the read-only channel of outbound board events for publisherLoop.
func (b *BoardEngine) Outbox() <-chan OutgoingMessage {
	return b.outbox
}

// Done is closed when BoardEngine.Run exits.
func (b *BoardEngine) Done() <-chan struct{} {
	return b.done
}

// EnqueueMQTTEvent pushes a decoded BoardEvent into the actor's inbox without blocking network callbacks.
func (b *BoardEngine) EnqueueMQTTEvent(ev protocol.BoardEvent) {
	b.sendInbox(ev)
}

// NotifyReset clears stale board state before subscribing on reconnect.
func (b *BoardEngine) NotifyReset() {
	b.sendInbox(connResetMsg{})
}

// NotifyConnected informs boardLoop that the MQTT session is online.
func (b *BoardEngine) NotifyConnected() {
	b.sendInbox(connStateMsg{Connected: true})
}

// NotifyDisconnected informs boardLoop that the MQTT session was lost.
func (b *BoardEngine) NotifyDisconnected() {
	b.sendInbox(connStateMsg{Connected: false})
}

// BufferOffline stores a critical event for re-transmission upon reconnect.
func (b *BoardEngine) BufferOffline(ev protocol.BoardEvent) {
	ev.UpdatedBids = nil
	b.offlineMu.Lock()
	b.offlineOutbox = append(b.offlineOutbox, ev)
	b.offlineMu.Unlock()
	b.offlineCount.Add(1)
}

// SubmitExternalTask submits a fire-and-forget TaskCFP received from TopicSubmit
// without creating an HTTP waiter and without overwriting an empty OriginClusterID.
func (b *BoardEngine) SubmitExternalTask(req protocol.TaskCFP) {
	req.ApplyDefaults()
	b.sendInbox(externalSubmitCmd{Task: req})
}

// SubmitTask submits a TaskCFP to the decentralized board and blocks until execution finishes,
// times out, disconnects, or ctx is cancelled.
func (b *BoardEngine) SubmitTask(ctx context.Context, req protocol.TaskCFP) (*protocol.TaskResult, error) {
	req.ApplyDefaults()
	if req.OriginClusterID == "" {
		req.OriginClusterID = b.clusterID
	}

	ch := make(chan httpWaiter, 1)
	b.waitersMu.Lock()
	b.waiters[req.TaskID] = ch
	b.waitersMu.Unlock()

	defer func() {
		b.waitersMu.Lock()
		if current, ok := b.waiters[req.TaskID]; ok && current == ch {
			delete(b.waiters, req.TaskID)
		}
		b.waitersMu.Unlock()
	}()

	if !b.sendInbox(submitCmd{Task: req}) {
		return nil, context.Canceled
	}

	select {
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		out := res.Result
		return &out, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.done:
		return nil, context.Canceled
	}
}

// Run executes the single-threaded actor loop until ctx is cancelled.
func (b *BoardEngine) Run(ctx context.Context) {
	b.runCtx = ctx
	defer b.stopOnce.Do(func() {
		close(b.done)
	})

	ticker := time.NewTicker(b.cfg.BoardTick)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			b.failAllWaiters(ctx.Err())
			return
		case msg := <-b.inbox:
			b.handleInbox(msg, time.Now())
		case <-ticker.C:
			b.drainInbox(time.Now())
			b.onTick(time.Now())
		}
	}
}

func (b *BoardEngine) sendInbox(msg any) bool {
	select {
	case b.inbox <- msg:
		return true
	case <-b.done:
		return false
	}
}

func (b *BoardEngine) drainInbox(now time.Time) {
	for {
		select {
		case msg := <-b.inbox:
			b.handleInbox(msg, now)
		default:
			return
		}
	}
}

func (b *BoardEngine) handleInbox(msg any, now time.Time) {
	switch m := msg.(type) {
	case protocol.BoardEvent:
		b.handleBoardEvent(m, now)
	case podFinishedMsg:
		b.handlePodFinished(m, now)
	case submitCmd:
		b.handleSubmitCmd(m, now)
	case externalSubmitCmd:
		b.handleExternalSubmitCmd(m, now)
	case connResetMsg:
		b.handleReset()
	case connStateMsg:
		if m.Connected {
			b.handleConnected(now)
		} else {
			b.handleDisconnected(now)
		}
	}
}

func (b *BoardEngine) handleSubmitCmd(cmd submitCmd, now time.Time) {
	if !b.mqttConnected {
		b.wakeWaiterErr(cmd.Task.TaskID, ErrNotConnected)
		return
	}

	taskCopy := cmd.Task
	ev := protocol.BoardEvent{
		Type:            protocol.EventTaskSubmit,
		Task:            &taskCopy,
		SubmittedAtNano: now.UnixNano(),
		QueueTTLMs:      b.cfg.QueueTimeout.Milliseconds(),
	}
	// Do not mark HTTP-submitted TASK_SUBMIT as offline-critical because handleDisconnected
	// already fails waiting HTTP clients with 503.
	b.emitEvent(ev, false)
}

func (b *BoardEngine) handleExternalSubmitCmd(cmd externalSubmitCmd, now time.Time) {
	if !b.mqttConnected {
		return
	}

	taskCopy := cmd.Task
	ev := protocol.BoardEvent{
		Type:            protocol.EventTaskSubmit,
		Task:            &taskCopy,
		SubmittedAtNano: now.UnixNano(),
		QueueTTLMs:      b.cfg.QueueTimeout.Milliseconds(),
	}
	b.emitEvent(ev, false)
}

func (b *BoardEngine) handleDisconnected(_ time.Time) {
	b.mqttConnected = false
	b.needsReset = true

	penalized := make(map[string]bool)
	if tid := b.activeClaimTaskID; tid != "" {
		if _, running := b.runningPods[tid]; !running {
			entry := b.tasks[tid]
			if entry == nil || entry.State != protocol.TaskStateClaiming || entry.BestClaim.ClusterID == "" || entry.BestClaim.ClusterID == b.clusterID {
				b.history.RecordTask(tid, false)
				penalized[tid] = true
			}
		}
		b.abortActiveClaim(tid)
	}
	for tid, entry := range b.tasks {
		if penalized[tid] {
			continue
		}
		if _, running := b.runningPods[tid]; running {
			continue
		}
		if (entry.State == protocol.TaskStateOpen && isBestBidder(entry.Bids, b.clusterID)) ||
			(entry.State == protocol.TaskStateClaiming && entry.BestClaim.ClusterID == b.clusterID) {
			b.history.RecordTask(tid, false)
			delete(entry.Bids, b.clusterID)
			entry.BestClaim = protocol.BidRecord{}
		}
	}

	b.failAllWaiters(ErrConnectionLost)
}

func isBestBidder(bids map[string]protocol.BidRecord, clusterID string) bool {
	best, ok := bestBid(bids)
	return ok && best.ClusterID == clusterID
}

func (b *BoardEngine) handleReset() {
	// Reset board state for fresh auctions while preserving SeqNo and active local Pod reservations.
	b.tasks = make(map[string]*TaskEntry)
	b.knownSeq = make(map[string]uint64)
	b.tombstones = make(map[string]TombstoneEntry)
	b.activeClaimTaskID = ""
	b.activeClaimSentAt = time.Time{}
	b.needsReset = false
}

func (b *BoardEngine) handleConnected(_ time.Time) {
	if b.needsReset {
		b.handleReset()
	}
	b.flushOfflineOutbox()
	b.mqttConnected = true
}

func (b *BoardEngine) flushOfflineOutbox() {
	b.offlineMu.Lock()
	pending := b.offlineOutbox
	b.offlineOutbox = nil
	b.offlineMu.Unlock()
	b.offlineCount.Store(0)

	for _, ev := range pending {
		ev.UpdatedBids = nil
		b.enqueueOutbox(OutgoingMessage{
			Topic:    protocol.TopicBoardEvents,
			Event:    ev,
			Critical: true,
		})
	}
}

func (b *BoardEngine) handleBoardEvent(ev protocol.BoardEvent, now time.Time) {
	if !b.mqttConnected && b.needsReset {
		return
	}
	if ev.SeqNo > 0 && ev.SeqNo <= b.knownSeq[ev.SenderClusterID] {
		return
	}
	if ev.SeqNo > b.knownSeq[ev.SenderClusterID] {
		b.knownSeq[ev.SenderClusterID] = ev.SeqNo
	}

	// Refresh TopBidderSince when the current ranking leader emits any event,
	// preventing false ClaimTimeout while the leader drains a burst queue one task at a time.
	for _, entry := range b.tasks {
		if entry.State == protocol.TaskStateOpen && entry.TopBidderID == ev.SenderClusterID {
			entry.TopBidderSince = now
		}
	}

	if len(ev.UpdatedBids) > 0 {
		b.applyUpdatedBids(ev.SenderClusterID, ev.UpdatedBids, now)
	}

	switch ev.Type {
	case protocol.EventTaskSubmit:
		b.handleTaskSubmitEvent(ev, now)
	case protocol.EventTaskTaken:
		b.handleTaskTakenEvent(ev, now)
	case protocol.EventTaskCompleted:
		b.handleTaskCompletedEvent(ev, now)
	case protocol.EventTaskExpired:
		b.handleTaskExpiredEvent(ev, now)
	case protocol.EventBidUpdate:
		// UpdatedBids already applied above.
	}
}

func (b *BoardEngine) applyUpdatedBids(sender string, updates map[string]protocol.BidUpdate, now time.Time) {
	for tid, upd := range updates {
		entry := b.tasks[tid]
		if entry == nil {
			continue
		}

		// Synchronize lease-expired re-auction if a peer's monotonic lease timer fired slightly earlier.
		if entry.State == protocol.TaskStateTaken &&
			upd.Attempt > entry.Attempt &&
			entry.Attempt < b.cfg.MaxAttempts &&
			entry.LeaseDeadline.Sub(now) <= b.cfg.LeaseGrace {
			_, runningLocally := b.runningPods[tid]
			b.reopenTaskForAttempt(entry, upd.Attempt, now, !runningLocally)
		}

		if entry.State != protocol.TaskStateOpen || upd.Attempt != entry.Attempt {
			continue
		}

		if upd.Withdraw {
			delete(entry.Bids, sender)
			if entry.TopBidderID == sender {
				entry.TopBidderID = ""
			}
			continue
		}

		if len(entry.Bids) == 0 && !now.Before(entry.BiddingDeadline) {
			entry.BiddingDeadline = now.Add(b.cfg.RebidWindow)
		}
		entry.Bids[sender] = protocol.BidRecord{
			ClusterID:   sender,
			Attempt:     upd.Attempt,
			Score:       upd.Score,
			ImageCached: upd.ImageCached,
		}
	}
}

func (b *BoardEngine) handleTaskSubmitEvent(ev protocol.BoardEvent, now time.Time) {
	if ev.Task == nil || ev.Task.TaskID == "" {
		return
	}
	task := *ev.Task
	if _, dead := b.tombstones[task.TaskID]; dead {
		return
	}
	if _, exists := b.tasks[task.TaskID]; exists {
		return
	}

	queueTTL := time.Duration(ev.QueueTTLMs) * time.Millisecond
	if queueTTL <= 0 {
		queueTTL = b.cfg.QueueTimeout
	}
	submittedAt := ev.SubmittedAtNano
	if submittedAt == 0 {
		submittedAt = now.UnixNano()
	}

	entry := &TaskEntry{
		Task:            task,
		SubmittedAtNano: submittedAt,
		QueueDeadline:   now.Add(queueTTL),
		State:           protocol.TaskStateOpen,
		Attempt:         1,
		BiddingDeadline: now.Add(b.cfg.BiddingWindow),
		Bids:            make(map[string]protocol.BidRecord),
	}
	b.tasks[task.TaskID] = entry

	if !b.canParticipateInTask(task) || b.resources == nil {
		return
	}

	res, err := b.resources.ResourcesForImage(b.reservations, task.Image)
	if err != nil || !res.CanFit(task) {
		return
	}

	score := b.scoreTask(res, task)
	b.emitEvent(protocol.BoardEvent{
		Type: protocol.EventBidUpdate,
		UpdatedBids: map[string]protocol.BidUpdate{
			task.TaskID: {
				Attempt:     1,
				Score:       score,
				ImageCached: res.ImageCached,
				Withdraw:    false,
			},
		},
	}, false)
}

func (b *BoardEngine) handleTaskTakenEvent(ev protocol.BoardEvent, now time.Time) {
	if _, dead := b.tombstones[ev.TaskID]; dead {
		return
	}
	entry := b.tasks[ev.TaskID]
	if entry == nil || ev.Attempt < entry.Attempt {
		return
	}

	if ev.Attempt > entry.Attempt {
		b.abortActiveClaim(ev.TaskID)
		entry.Attempt = ev.Attempt
		entry.State = protocol.TaskStateOpen
		entry.Bids = make(map[string]protocol.BidRecord)
		entry.TopBidderID = ""
		entry.TopBidderSince = time.Time{}
		entry.BestClaim = protocol.BidRecord{}
		entry.ClaimDeadline = time.Time{}
		entry.LeaseDeadline = time.Time{}
	}

	cand := protocol.BidRecord{
		ClusterID:   ev.SenderClusterID,
		Attempt:     ev.Attempt,
		Score:       ev.ClaimScore,
		ImageCached: ev.ClaimImageCached,
	}

	switch entry.State {
	case protocol.TaskStateOpen:
		entry.State = protocol.TaskStateClaiming
		entry.BestClaim = cand
		entry.ClaimDeadline = now.Add(b.cfg.ClaimWindow)
	case protocol.TaskStateClaiming:
		if protocol.IsBetterBid(cand, entry.BestClaim) {
			entry.BestClaim = cand
		}
	case protocol.TaskStateTaken:
		if ev.SenderClusterID == b.clusterID && b.activeClaimTaskID == ev.TaskID {
			b.abortActiveClaim(ev.TaskID)
		}
	}
}

func (b *BoardEngine) handleTaskCompletedEvent(ev protocol.BoardEvent, now time.Time) {
	if entry, ok := b.tasks[ev.TaskID]; ok {
		if ev.Attempt < entry.Attempt && (ev.Result == nil || ev.Result.Status != protocol.TaskStatusSucceeded) {
			return
		}
	}

	if b.activeClaimTaskID == ev.TaskID {
		b.abortActiveClaim(ev.TaskID)
	}
	delete(b.tasks, ev.TaskID)

	var res protocol.TaskResult
	if ev.Result != nil {
		res = *ev.Result
	} else {
		res = protocol.TaskResult{
			TaskID:    ev.TaskID,
			ClusterID: ev.SenderClusterID,
			Status:    protocol.TaskStatusSucceeded,
		}
	}

	b.tombstones[ev.TaskID] = TombstoneEntry{
		TaskID:    ev.TaskID,
		Attempt:   ev.Attempt,
		Result:    res,
		ExpiresAt: now.Add(b.cfg.TombstoneTTL),
		Status:    res.Status,
	}

	b.wakeWaiterResult(ev.TaskID, res)
}

func (b *BoardEngine) handleTaskExpiredEvent(ev protocol.BoardEvent, now time.Time) {
	if _, dead := b.tombstones[ev.TaskID]; dead {
		return
	}
	if b.activeClaimTaskID == ev.TaskID {
		b.abortActiveClaim(ev.TaskID)
	}
	delete(b.tasks, ev.TaskID)

	status := protocol.TaskStatusTimeout
	if ev.Result != nil && ev.Result.Status != "" {
		status = ev.Result.Status
	}
	b.tombstones[ev.TaskID] = TombstoneEntry{
		TaskID:    ev.TaskID,
		Attempt:   ev.Attempt,
		ExpiresAt: now.Add(b.cfg.TombstoneTTL),
		Status:    status,
	}
	b.wakeWaiterErr(ev.TaskID, ErrQueueTimeout)
}

func (b *BoardEngine) handlePodFinished(msg podFinishedMsg, now time.Time) {
	b.reservations.Release(msg.TaskID)
	info, exists := b.runningPods[msg.TaskID]
	delete(b.runningPods, msg.TaskID)

	if exists && msg.Result.Status == protocol.TaskStatusSucceeded && info.Image != "" && b.resources != nil {
		b.resources.MarkImageCached(info.Image)
	}
	b.history.RecordResult(msg.Result)

	resCopy := msg.Result
	ev := protocol.BoardEvent{
		Type:    protocol.EventTaskCompleted,
		TaskID:  msg.TaskID,
		Attempt: msg.Attempt,
		Result:  &resCopy,
	}

	if !b.mqttConnected {
		delete(b.tasks, msg.TaskID)
		b.tombstones[msg.TaskID] = TombstoneEntry{
			TaskID:    msg.TaskID,
			Attempt:   msg.Attempt,
			Result:    resCopy,
			ExpiresAt: now.Add(b.cfg.TombstoneTTL),
			Status:    resCopy.Status,
		}
		b.wakeWaiterResult(msg.TaskID, resCopy)
		b.assignEventMetadata(&ev, now)
		b.BufferOffline(ev)
		return
	}

	ev.UpdatedBids = b.computeUpdatedBids(msg.TaskID)
	b.emitEvent(ev, true)
}

func (b *BoardEngine) onTick(now time.Time) {
	if b.mqttConnected && b.offlineCount.Load() > 0 {
		b.flushOfflineOutbox()
	}

	for id, tomb := range b.tombstones {
		if !now.Before(tomb.ExpiresAt) {
			delete(b.tombstones, id)
		}
	}

	// Guard against a lost/unconfirmed local TASK_TAKEN claim lock.
	if b.activeClaimTaskID != "" {
		entry := b.tasks[b.activeClaimTaskID]
		if entry == nil || (entry.State == protocol.TaskStateOpen && !b.activeClaimSentAt.IsZero() && now.Sub(b.activeClaimSentAt) >= 2*b.cfg.ClaimTimeout) {
			b.abortActiveClaim(b.activeClaimTaskID)
		}
	}

	ordered := b.sortedTasks()
	for _, entry := range ordered {
		switch entry.State {
		case protocol.TaskStateOpen:
			if !now.Before(entry.QueueDeadline) {
				b.expireQueuedTask(entry, now)
				continue
			}
			if !b.mqttConnected || now.Before(entry.BiddingDeadline) || len(entry.Bids) == 0 {
				continue
			}
			b.evaluateOpenTask(entry, now)

		case protocol.TaskStateClaiming:
			if !now.Before(entry.ClaimDeadline) {
				b.finalizeClaim(entry, now)
			}

		case protocol.TaskStateTaken:
			if !now.Before(entry.LeaseDeadline) {
				b.handleLeaseExpired(entry, now)
			}
		}
	}
}

func (b *BoardEngine) sortedTasks() []*TaskEntry {
	ordered := make([]*TaskEntry, 0, len(b.tasks))
	for _, entry := range b.tasks {
		ordered = append(ordered, entry)
	}
	sort.Slice(ordered, func(i, j int) bool {
		return protocol.IsEarlierTask(
			ordered[i].SubmittedAtNano, ordered[i].Task.TaskID,
			ordered[j].SubmittedAtNano, ordered[j].Task.TaskID,
		)
	})
	return ordered
}

func (b *BoardEngine) expireQueuedTask(entry *TaskEntry, now time.Time) {
	tid := entry.Task.TaskID
	if b.activeClaimTaskID == tid {
		b.abortActiveClaim(tid)
	}
	delete(b.tasks, tid)
	b.tombstones[tid] = TombstoneEntry{
		TaskID:    tid,
		Attempt:   entry.Attempt,
		ExpiresAt: now.Add(b.cfg.TombstoneTTL),
		Status:    protocol.TaskStatusTimeout,
	}
	b.wakeWaiterErr(tid, ErrQueueTimeout)

	if b.mqttConnected && entry.Task.OriginClusterID == b.clusterID {
		b.emitEvent(protocol.BoardEvent{
			Type:    protocol.EventTaskExpired,
			TaskID:  tid,
			Attempt: entry.Attempt,
			Result: &protocol.TaskResult{
				TaskID:    tid,
				ClusterID: b.clusterID,
				Status:    protocol.TaskStatusTimeout,
			},
		}, false)
	}
}

func (b *BoardEngine) evaluateOpenTask(entry *TaskEntry, now time.Time) {
	best, ok := bestBid(entry.Bids)
	if !ok {
		return
	}

	if entry.TopBidderID != best.ClusterID {
		entry.TopBidderID = best.ClusterID
		entry.TopBidderSince = now
	} else if best.ClusterID != b.clusterID && now.Sub(entry.TopBidderSince) >= b.cfg.ClaimTimeout {
		delete(entry.Bids, best.ClusterID)
		entry.TopBidderID = ""
		return
	}

	if best.ClusterID != b.clusterID || b.activeClaimTaskID != "" {
		return
	}

	tid := entry.Task.TaskID
	var res model.ClusterResources
	reserved := false
	if b.resources != nil {
		if r, err := b.resources.ResourcesForImage(b.reservations, entry.Task.Image); err == nil {
			res = r
			reserved, _ = b.reservations.ReserveIfFits(res, entry.Task)
		}
	}
	if !reserved {
		delete(entry.Bids, b.clusterID)
		entry.TopBidderID = ""
		deltaBids := b.computeUpdatedBids(tid)
		if deltaBids == nil {
			deltaBids = make(map[string]protocol.BidUpdate)
		}
		deltaBids[tid] = protocol.BidUpdate{
			Attempt:  entry.Attempt,
			Withdraw: true,
		}
		b.emitEvent(protocol.BoardEvent{
			Type:        protocol.EventBidUpdate,
			UpdatedBids: deltaBids,
		}, false)
		return
	}

	b.activeClaimTaskID = tid
	b.activeClaimSentAt = now

	deltaBids := b.computeUpdatedBids(tid)
	b.emitEvent(protocol.BoardEvent{
		Type:             protocol.EventTaskTaken,
		TaskID:           tid,
		Attempt:          entry.Attempt,
		ClaimScore:       best.Score,
		ClaimImageCached: best.ImageCached,
		UpdatedBids:      deltaBids,
	}, false)
}

func (b *BoardEngine) finalizeClaim(entry *TaskEntry, now time.Time) {
	tid := entry.Task.TaskID
	entry.State = protocol.TaskStateTaken
	entry.LeaseDeadline = now.Add(b.cfg.ExecutionTimeout + b.cfg.LeaseGrace)

	if b.activeClaimTaskID != tid {
		return
	}

	b.activeClaimTaskID = ""
	b.activeClaimSentAt = time.Time{}

	if entry.BestClaim.ClusterID == b.clusterID {
		b.runningPods[tid] = runningPodInfo{
			Attempt: entry.Attempt,
			Image:   entry.Task.Image,
		}
		go b.runPod(entry.Task, entry.Attempt)
		return
	}

	// Lost collision in ClaimWindow: release local reservation and restore open bids.
	b.reservations.Release(tid)
	if !b.mqttConnected {
		return
	}
	if deltaBids := b.computeUpdatedBids(""); len(deltaBids) > 0 {
		b.emitEvent(protocol.BoardEvent{
			Type:        protocol.EventBidUpdate,
			UpdatedBids: deltaBids,
		}, false)
	}
}

func (b *BoardEngine) handleLeaseExpired(entry *TaskEntry, now time.Time) {
	if entry.Attempt < b.cfg.MaxAttempts {
		b.reopenTaskForAttempt(entry, entry.Attempt+1, now, true)
		return
	}

	tid := entry.Task.TaskID
	if b.activeClaimTaskID == tid {
		b.abortActiveClaim(tid)
	}
	delete(b.tasks, tid)
	b.tombstones[tid] = TombstoneEntry{
		TaskID:    tid,
		Attempt:   entry.Attempt,
		ExpiresAt: now.Add(b.cfg.TombstoneTTL),
		Status:    protocol.TaskStatusTimeout,
	}
	b.wakeWaiterErr(tid, ErrLeaseTimeout)
}

func (b *BoardEngine) reopenTaskForAttempt(entry *TaskEntry, newAttempt int, now time.Time, emitBid bool) {
	entry.Attempt = newAttempt
	entry.State = protocol.TaskStateOpen
	entry.Bids = make(map[string]protocol.BidRecord)
	entry.TopBidderID = ""
	entry.TopBidderSince = time.Time{}
	entry.BestClaim = protocol.BidRecord{}
	entry.ClaimDeadline = time.Time{}
	entry.LeaseDeadline = time.Time{}
	entry.QueueDeadline = now.Add(b.cfg.QueueTimeout)
	entry.BiddingDeadline = now.Add(b.cfg.BiddingWindow)

	if !emitBid || !b.mqttConnected || !b.canParticipateInTask(entry.Task) || b.resources == nil {
		return
	}

	res, err := b.resources.ResourcesForImage(b.reservations, entry.Task.Image)
	if err != nil || !res.CanFit(entry.Task) {
		return
	}
	b.emitEvent(protocol.BoardEvent{
		Type: protocol.EventBidUpdate,
		UpdatedBids: map[string]protocol.BidUpdate{
			entry.Task.TaskID: {
				Attempt:     newAttempt,
				Score:       b.scoreTask(res, entry.Task),
				ImageCached: res.ImageCached,
				Withdraw:    false,
			},
		},
	}, false)
}

func (b *BoardEngine) computeUpdatedBids(excludeTaskID string) map[string]protocol.BidUpdate {
	if b.resources == nil {
		return nil
	}

	var openTasks []*TaskEntry
	for _, entry := range b.tasks {
		if entry.State == protocol.TaskStateOpen && entry.Task.TaskID != excludeTaskID {
			openTasks = append(openTasks, entry)
		}
	}
	if len(openTasks) == 0 {
		return nil
	}

	var delta map[string]protocol.BidUpdate
	for _, entry := range openTasks {
		if !b.canParticipateInTask(entry.Task) {
			continue
		}
		res, err := b.resources.ResourcesForImage(b.reservations, entry.Task.Image)
		if err != nil {
			continue
		}
		prevBid, hadBid := entry.Bids[b.clusterID]
		if res.CanFit(entry.Task) {
			score := b.scoreTask(res, entry.Task)
			if !hadBid || prevBid.Score != score || prevBid.ImageCached != res.ImageCached {
				if delta == nil {
					delta = make(map[string]protocol.BidUpdate)
				}
				delta[entry.Task.TaskID] = protocol.BidUpdate{
					Attempt:     entry.Attempt,
					Score:       score,
					ImageCached: res.ImageCached,
					Withdraw:    false,
				}
			}
		} else if hadBid {
			if delta == nil {
				delta = make(map[string]protocol.BidUpdate)
			}
			delta[entry.Task.TaskID] = protocol.BidUpdate{
				Attempt:  entry.Attempt,
				Withdraw: true,
			}
		}
	}
	return delta
}

func (b *BoardEngine) runPod(task protocol.TaskCFP, attempt int) {
	baseCtx := b.runCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}

	res := b.executor.Execute(baseCtx, task)
	log.Printf("[DRAB POD COMPLETED] Task %s (attempt %d) finished with status %s in %dms",
		task.TaskID, attempt, res.Status, res.DurationMs)

	b.sendInbox(podFinishedMsg{
		TaskID:  task.TaskID,
		Attempt: attempt,
		Result:  res,
	})
}

func (b *BoardEngine) canParticipateInTask(task protocol.TaskCFP) bool {
	return b.cfg.AllowLocalExecution || task.OriginClusterID != b.clusterID
}

func (b *BoardEngine) abortActiveClaim(taskID string) {
	if taskID == "" {
		return
	}
	if b.activeClaimTaskID == taskID {
		b.activeClaimTaskID = ""
		b.activeClaimSentAt = time.Time{}
	}
	if _, running := b.runningPods[taskID]; !running {
		b.reservations.Release(taskID)
	}
}

func (b *BoardEngine) assignEventMetadata(ev *protocol.BoardEvent, now time.Time) {
	b.seqNo++
	ev.SeqNo = b.seqNo
	ev.SenderClusterID = b.clusterID
	ev.EventID = fmt.Sprintf("%s-%d", b.clusterID, ev.SeqNo)
	ev.SentAtUnixMs = now.UnixMilli()
}

func (b *BoardEngine) emitEvent(ev protocol.BoardEvent, critical bool) {
	b.assignEventMetadata(&ev, time.Now())
	b.enqueueOutbox(OutgoingMessage{
		Topic:    protocol.TopicBoardEvents,
		Event:    ev,
		Critical: critical,
	})
}

func (b *BoardEngine) enqueueOutbox(msg OutgoingMessage) {
	select {
	case b.outbox <- msg:
	case <-b.done:
	}
}

func (b *BoardEngine) wakeWaiterResult(taskID string, res protocol.TaskResult) {
	b.waitersMu.Lock()
	ch, ok := b.waiters[taskID]
	if ok {
		delete(b.waiters, taskID)
	}
	b.waitersMu.Unlock()

	if ok {
		select {
		case ch <- httpWaiter{Result: res}:
		default:
		}
		close(ch)
	}
}

func (b *BoardEngine) wakeWaiterErr(taskID string, err error) {
	b.waitersMu.Lock()
	ch, ok := b.waiters[taskID]
	if ok {
		delete(b.waiters, taskID)
	}
	b.waitersMu.Unlock()

	if ok {
		select {
		case ch <- httpWaiter{Err: err}:
		default:
		}
		close(ch)
	}
}

func (b *BoardEngine) failAllWaiters(err error) {
	b.waitersMu.Lock()
	pending := b.waiters
	b.waiters = make(map[string]chan httpWaiter)
	b.waitersMu.Unlock()

	for _, ch := range pending {
		select {
		case ch <- httpWaiter{Err: err}:
		default:
		}
		close(ch)
	}
}

func bestBid(bids map[string]protocol.BidRecord) (protocol.BidRecord, bool) {
	var best protocol.BidRecord
	first := true
	for _, bid := range bids {
		if first || protocol.IsBetterBid(bid, best) {
			best = bid
			first = false
		}
	}
	return best, !first
}
