package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"dispatcher/strategy"
	"k8s-mqtt-agent/pkg/protocol"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

var taskSeq atomic.Uint64

const (
	defaultAckChanCapacity    = 16
	defaultResultChanCapacity = 1
	defaultDispatcherClientID = "clusterless-central-dispatcher"
	endpointSubmit            = "/submit"

	defaultTaskImage = "busybox:latest"
)

var defaultTaskCommand = []string{"sh", "-c", "echo 'Running serverless task...'; sleep 2; echo 'Task done'"}

// AuctionSession is responsible for managing messages related to auction for task specified by taskID.
type AuctionSession struct {
	taskID          string
	originClusterID string
	mqttClient      mqtt.Client

	mu         sync.Mutex
	bids       []protocol.BidPayload
	ackChan    chan protocol.AckPayload
	resultChan chan protocol.TaskResult
}

// newAuctionSession creates new [AuctionSession]
func newAuctionSession(taskID, originClusterID string, client mqtt.Client) *AuctionSession {
	return &AuctionSession{
		taskID:          taskID,
		originClusterID: originClusterID,
		mqttClient:      client,
		bids:            make([]protocol.BidPayload, 0),
		ackChan:         make(chan protocol.AckPayload, defaultAckChanCapacity),
		resultChan:      make(chan protocol.TaskResult, defaultResultChanCapacity),
	}
}

func (s *AuctionSession) TaskID() string {
	return s.taskID
}

func (s *AuctionSession) OriginClusterID() string {
	return s.originClusterID
}

// PublishCFP publishes given task to [protocol.TopicCFP].
// This function is blocking.
func (s *AuctionSession) PublishCFP(ctx context.Context, task protocol.TaskCFP) error {
	data, err := json.Marshal(task)
	if err != nil {
		return fmt.Errorf("marshal CFP error: %w", err)
	}

	log.Printf("[CFP PUBLISHED] Task: %s | Origin: %s | Image: %s | MinCPU: %dm | MinMem: %dMiB",
		task.TaskID, task.OriginClusterID, task.Image, task.MinCPUMilli, task.MinMemMiB)

	token := s.mqttClient.Publish(protocol.TopicCFP, protocol.MQTTQoS, false, data)
	token.Wait()
	return token.Error()
}

// CollectBids collects all bids placed in current session during configured time window.
func (s *AuctionSession) CollectBids(ctx context.Context, duration time.Duration) ([]protocol.BidPayload, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(duration):
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	bidsCopy := make([]protocol.BidPayload, len(s.bids))
	copy(bidsCopy, s.bids)
	return bidsCopy, nil
}

// Dispatch clears ackChan and publishes task to [protocol.TopicExecute] for given clusterID
// This function is blocking.
func (s *AuctionSession) Dispatch(ctx context.Context, clusterID string, task protocol.TaskCFP) error {
	for {
		select {
		case <-s.ackChan:
		default:
			goto drained
		}
	}
drained:

	data, err := json.Marshal(task)
	if err != nil {
		return fmt.Errorf("marshal task error: %w", err)
	}

	topic := protocol.TopicExecute(clusterID)
	token := s.mqttClient.Publish(topic, protocol.MQTTQoS, false, data)
	token.Wait()
	return token.Error()
}

// AwaitAck awaits for [protocol.AckPayload] from cluster specified by ID.
func (s *AuctionSession) AwaitAck(ctx context.Context, clusterID string, timeout time.Duration) (protocol.AckPayload, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return protocol.AckPayload{}, ctx.Err()
		case <-timer.C:
			return protocol.AckPayload{}, fmt.Errorf("timeout waiting for ACK from cluster %s after %v", clusterID, timeout)
		case ack := <-s.ackChan:
			if ack.ClusterID == clusterID {
				return ack, nil
			}
			log.Printf("[ACK IGNORED] Received ACK from cluster %s while expecting %s", ack.ClusterID, clusterID)
		}
	}
}


// AwaitResult awaits for [protocol.TaskResult] until timeout.
func (s *AuctionSession) AwaitResult(ctx context.Context, timeout time.Duration) (*protocol.TaskResult, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return nil, fmt.Errorf("execution timeout waiting for result of task %s after %v", s.taskID, timeout)
	case res := <-s.resultChan:
		return &res, nil
	}
}

// AddBid adds bid to current session unless cluster is the origin of task.
func (s *AuctionSession) AddBid(bid protocol.BidPayload) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.originClusterID != "" && bid.ClusterID == s.originClusterID {
		log.Printf("[BID IGNORED] Cluster %s is the origin of task %s", bid.ClusterID, bid.TaskID)
		return
	}
	s.bids = append(s.bids, bid)
	log.Printf("[BID RECEIVED] Task: %s | Cluster: %s | AvailCPU: %dm | AvailMem: %dMiB | Cached: %v | Score: %d",
		bid.TaskID, bid.ClusterID, bid.AvailCPUMilli, bid.AvailMemMiB, bid.ImageCached, bid.Score)
}

// NotifyAck sends ack to ackChan. If ackChan is full ack will be dropped.
func (s *AuctionSession) NotifyAck(ack protocol.AckPayload) {
	select {
	case s.ackChan <- ack:
	default:
		log.Printf("[WARN] Ack channel full for task %s, dropping ack from %s", ack.TaskID, ack.ClusterID)
	}
}

// NotifyResult sends res to resultChan. If resultChan is full res will be dropped.
func (s *AuctionSession) NotifyResult(res protocol.TaskResult) {
	select {
	case s.resultChan <- res:
	default:
		log.Printf("[WARN] Result channel full for task %s, dropping result from %s", res.TaskID, res.ClusterID)
	}
}

type allocResult struct {
	alloc *strategy.Allocation
	err   error
}

type queuedTask struct {
	task     protocol.TaskCFP
	deadline time.Time
	ctx      context.Context
	doneChan chan allocResult
}

// Dispatcher is responsible for managing [AuctionSession]s and choosing winner.
type Dispatcher struct {
	mqttClient mqtt.Client
	strategy   strategy.AuctioneerStrategy
	auctionMgr strategy.AuctionManager
	mu         sync.Mutex
	sessions   map[string]*AuctionSession

	queueTimeout      time.Duration
	retryInterval     time.Duration
	queueMu           sync.Mutex
	queue             []*queuedTask
	enqueueNotifyChan chan struct{}
	resourceFreedChan chan struct{}
	stopOnce          sync.Once
	stopChan          chan struct{}
}

// NewDispatcher creates new [Dispatcher]. If start is nil then [protocol.DefaultStrategy] is used.
func NewDispatcher(client mqtt.Client, strat strategy.AuctioneerStrategy) *Dispatcher {
	return NewDispatcherWithQueue(client, strat, protocol.DefaultQueueTimeout, protocol.DefaultQueueRetryInterval)
}

func NewDispatcherWithQueue(client mqtt.Client, strat strategy.AuctioneerStrategy, queueTimeout, retryInterval time.Duration) *Dispatcher {
	if strat == nil {
		strat = strategy.ResolveStrategy(protocol.DefaultStrategy)
	}
	if retryInterval <= 0 {
		retryInterval = protocol.DefaultQueueRetryInterval
	}
	d := &Dispatcher{
		mqttClient:        client,
		strategy:          strat,
		sessions:          make(map[string]*AuctionSession),
		queueTimeout:      queueTimeout,
		retryInterval:     retryInterval,
		queue:             make([]*queuedTask, 0),
		enqueueNotifyChan: make(chan struct{}, 1),
		resourceFreedChan: make(chan struct{}, 1),
		stopChan:          make(chan struct{}),
	}
	d.auctionMgr = d
	go d.queueWorkerLoop()
	return d
}

func (d *Dispatcher) Close() {
	d.stopOnce.Do(func() {
		close(d.stopChan)
	})
}

func (d *Dispatcher) Strategy() strategy.AuctioneerStrategy {
	return d.strategy
}

// NewAuction creates new [AuctionSession]. Returns [AuctionSession], cleanup function, error.
func (d *Dispatcher) NewAuction(ctx context.Context, task protocol.TaskCFP) (strategy.AuctionSession, func(), error) {
	session := d.registerSession(task.TaskID, task.OriginClusterID)
	cleanup := func() {
		d.removeSession(task.TaskID, session)
	}
	return session, cleanup, nil
}

// registerSession registers and returns new [AuctionSession] for specified task.
func (d *Dispatcher) registerSession(taskID, originCluster string) *AuctionSession {
	d.mu.Lock()
	defer d.mu.Unlock()
	session := newAuctionSession(taskID, originCluster, d.mqttClient)
	d.sessions[taskID] = session
	return session
}

// removeSession removes [AuctionSession] for specified task.
func (d *Dispatcher) removeSession(taskID string, session *AuctionSession) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if current, exists := d.sessions[taskID]; exists && current == session {
		delete(d.sessions, taskID)
	}
}

// handleBid adds bid extracted from msg to [AuctionSession]. 
// If [AuctionSession] for task related to bid doesn't exist then bid is dropped. 
func (d *Dispatcher) handleBid(client mqtt.Client, msg mqtt.Message) {
	var bid protocol.BidPayload
	if err := json.Unmarshal(msg.Payload(), &bid); err != nil {
		log.Printf("[ERROR] Invalid bid payload: %v", err)
		return
	}

	d.mu.Lock()
	session, exists := d.sessions[bid.TaskID]
	d.mu.Unlock()

	if exists {
		session.AddBid(bid)
	}
}

// handleAck adds ack extracted from msg to [AuctionSession]. 
// If [AuctionSession] for task related to ack doesn't exist then ack is dropped. 
func (d *Dispatcher) handleAck(client mqtt.Client, msg mqtt.Message) {
	var ack protocol.AckPayload
	if err := json.Unmarshal(msg.Payload(), &ack); err != nil {
		log.Printf("[ERROR] Invalid ack payload: %v", err)
		return
	}

	d.mu.Lock()
	session, exists := d.sessions[ack.TaskID]
	d.mu.Unlock()

	if exists {
		log.Printf("[ACK RECEIVED] Task: %s | Cluster: %s | Status: %s | Reason: %s",
			ack.TaskID, ack.ClusterID, ack.Status, ack.Reason)
		session.NotifyAck(ack)
	}
}

// handleResult adds result extracted from msg to [AuctionSession]. 
// If [AuctionSession] for task related to result doesn't exist then result is dropped. 
func (d *Dispatcher) handleResult(client mqtt.Client, msg mqtt.Message) {
	var res protocol.TaskResult
	if err := json.Unmarshal(msg.Payload(), &res); err != nil {
		log.Printf("[ERROR] Invalid result payload: %v", err)
		return
	}

	d.mu.Lock()
	session, exists := d.sessions[res.TaskID]
	d.mu.Unlock()

	if exists {
		log.Printf("[TASK COMPLETED] Task: %s | Cluster: %s | Status: %s | Duration: %dms",
			res.TaskID, res.ClusterID, res.Status, res.DurationMs)
		session.NotifyResult(res)
	}
	d.notifyResourcesFreed()
}

func (d *Dispatcher) notifyResourcesFreed() {
	select {
	case d.resourceFreedChan <- struct{}{}:
	default:
	}
}

func (d *Dispatcher) enqueue(item *queuedTask) {
	d.queueMu.Lock()
	d.queue = append(d.queue, item)
	qLen := len(d.queue)
	d.queueMu.Unlock()

	log.Printf("[QUEUE ENQUEUED] Task %s added to FIFO queue (position: %d, timeout: %v)",
		item.task.TaskID, qLen, d.queueTimeout)

	select {
	case d.enqueueNotifyChan <- struct{}{}:
	default:
	}
}

func (d *Dispatcher) evictExpired() {
	d.queueMu.Lock()
	defer d.queueMu.Unlock()

	if len(d.queue) == 0 {
		return
	}

	now := time.Now()
	kept := d.queue[:0]
	for _, item := range d.queue {
		if item.ctx.Err() != nil {
			item.doneChan <- allocResult{err: item.ctx.Err()}
			continue
		}
		if !now.Before(item.deadline) {
			log.Printf("[QUEUE TIMEOUT] Task %s expired waiting in FIFO queue", item.task.TaskID)
			item.doneChan <- allocResult{
				err: fmt.Errorf("%w: task %s", strategy.ErrQueueTimeout, item.task.TaskID),
			}
			continue
		}
		kept = append(kept, item)
	}
	for i := len(kept); i < len(d.queue); i++ {
		d.queue[i] = nil
	}
	d.queue = kept
}

func (d *Dispatcher) peekQueue() (*queuedTask, time.Duration) {
	d.queueMu.Lock()
	defer d.queueMu.Unlock()

	if len(d.queue) == 0 {
		return nil, 0
	}
	first := d.queue[0]
	wait := time.Until(first.deadline)
	if d.retryInterval < wait {
		wait = d.retryInterval
	}
	if wait < 0 {
		wait = 0
	}
	return first, wait
}

func (d *Dispatcher) popQueue(target *queuedTask) bool {
	d.queueMu.Lock()
	removed := d.removeLocked(target)
	d.queueMu.Unlock()

	if removed {
		select {
		case d.enqueueNotifyChan <- struct{}{}:
		default:
		}
	}
	return removed
}

func (d *Dispatcher) completeQueuedTask(target *queuedTask, res allocResult) bool {
	d.queueMu.Lock()
	defer d.queueMu.Unlock()

	if d.removeLocked(target) {
		target.doneChan <- res
		return true
	}
	return false
}

func (d *Dispatcher) removeLocked(target *queuedTask) bool {
	for i, item := range d.queue {
		if item == target {
			copy(d.queue[i:], d.queue[i+1:])
			d.queue[len(d.queue)-1] = nil
			d.queue = d.queue[:len(d.queue)-1]
			return true
		}
	}
	return false
}

func (d *Dispatcher) drainQueueOnStop() {
	d.queueMu.Lock()
	defer d.queueMu.Unlock()

	errClosed := errors.New("dispatcher closed")
	for i, item := range d.queue {
		item.doneChan <- allocResult{err: errClosed}
		d.queue[i] = nil
	}
	d.queue = d.queue[:0]
}

func (d *Dispatcher) processQueue() {
	for {
		d.evictExpired()

		item, _ := d.peekQueue()
		if item == nil {
			return
		}

		log.Printf("[QUEUE RETRY] Retrying task %s from front of FIFO queue (remaining TTL: %v)",
			item.task.TaskID, time.Until(item.deadline).Round(time.Millisecond))

		allocCtx, cancel := context.WithDeadline(item.ctx, item.deadline)
		alloc, err := d.strategy.Allocate(allocCtx, d.auctionMgr, item.task)
		cancel()

		if err == nil && alloc != nil {
			if d.completeQueuedTask(item, allocResult{alloc: alloc}) {
				log.Printf("[QUEUE ALLOCATED] Queued task %s accepted by cluster %s", item.task.TaskID, alloc.ClusterID)
			} else if alloc.Cleanup != nil {
				alloc.Cleanup()
			}
			continue
		}

		if item.ctx.Err() != nil {
			d.completeQueuedTask(item, allocResult{err: item.ctx.Err()})
			continue
		}

		if !time.Now().Before(item.deadline) || errors.Is(err, context.DeadlineExceeded) {
			if d.completeQueuedTask(item, allocResult{
				err: fmt.Errorf("%w: task %s", strategy.ErrQueueTimeout, item.task.TaskID),
			}) {
				log.Printf("[QUEUE TIMEOUT] Task %s expired in FIFO queue", item.task.TaskID)
			}
			continue
		}

		if strategy.IsNoResourcesError(err) {
			// Clusters still have no resources; leave task at the front of the FIFO queue and wait.
			return
		}

		d.completeQueuedTask(item, allocResult{err: err})
	}
}

func (d *Dispatcher) queueWorkerLoop() {
	defer d.drainQueueOnStop()

	for {
		d.evictExpired()
		first, waitDur := d.peekQueue()

		if first == nil {
			select {
			case <-d.stopChan:
				return
			case <-d.enqueueNotifyChan:
			case <-d.resourceFreedChan:
			}
			continue
		}

		timer := time.NewTimer(waitDur)
		select {
		case <-d.stopChan:
			timer.Stop()
			return
		case <-d.enqueueNotifyChan:
			timer.Stop()
		case <-d.resourceFreedChan:
			timer.Stop()
			d.processQueue()
		case <-timer.C:
			d.processQueue()
		}
	}
}

// handleMQTTRequest starts new goroutine for [Dispatcher.runAuction] for [protocol.TaskCFP] extracted from msg.
func (d *Dispatcher) handleMQTTRequest(client mqtt.Client, msg mqtt.Message) {
	var req protocol.TaskCFP
	if err := json.Unmarshal(msg.Payload(), &req); err != nil {
		log.Printf("[ERROR] Invalid task request payload: %v", err)
		return
	}

	go func(t protocol.TaskCFP) {
		_, _ = d.runAuction(context.Background(), t)
	}(req)
}

// runAction runs auction according to [strategy.Strategy] specified in [Dispatcher].
// If any field of req is not specified then default value will be used for this field.
func (d *Dispatcher) runAuction(ctx context.Context, req protocol.TaskCFP) (*protocol.TaskResult, error) {
	if req.TaskID == "" {
		req.TaskID = fmt.Sprintf("job-%d-%d", time.Now().UnixMilli(), taskSeq.Add(1))
	}
	if req.Image == "" {
		req.Image = defaultTaskImage
	}
	if len(req.Command) == 0 {
		req.Command = defaultTaskCommand
	}
	if req.MinCPUMilli == 0 {
		req.MinCPUMilli = protocol.DefaultTaskMinCPUMilli
	}
	if req.MinMemMiB == 0 {
		req.MinMemMiB = protocol.DefaultTaskMinMemMiB
	}

	alloc, err := d.strategy.Allocate(ctx, d.auctionMgr, req)
	if err == nil {
		return alloc.AwaitResult(ctx)
	}

	if !strategy.IsNoResourcesError(err) || d.queueTimeout <= 0 {
		return nil, err
	}

	item := &queuedTask{
		task:     req,
		deadline: time.Now().Add(d.queueTimeout),
		ctx:      ctx,
		doneChan: make(chan allocResult, 1),
	}
	d.enqueue(item)

	select {
	case res := <-item.doneChan:
		if res.err != nil {
			return nil, res.err
		}
		return res.alloc.AwaitResult(ctx)
	case <-ctx.Done():
		if !d.popQueue(item) {
			res := <-item.doneChan
			if res.alloc != nil && res.alloc.Cleanup != nil {
				res.alloc.Cleanup()
			}
		}
		return nil, ctx.Err()
	}
}

// handleHTTPSubmit runs auction for [protocol.TaskCFP] extracted from r.
// Only POST requests are accepted.
func (d *Dispatcher) handleHTTPSubmit(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req protocol.TaskCFP
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid JSON payload", http.StatusBadRequest)
		return
	}

	res, err := d.runAuction(r.Context(), req)
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}

	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(res)
}

// getEnv returns value of environmental variable specified by key. If lookup fails fallback is returned. 
func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok {
		return val
	}
	return fallback
}

func getDurationEnv(key string, fallback time.Duration) time.Duration {
	if val, ok := os.LookupEnv(key); ok {
		if d, err := time.ParseDuration(val); err == nil && d > 0 {
			return d
		}
	}
	return fallback
}

func main() {
	strategyFlag := flag.String("strategy", getEnv("DISPATCHER_STRATEGY", protocol.DefaultStrategy), "Auctioneer strategy: 'fallback' (ranking fallback) or 'reauction'")
	brokerFlag := flag.String("broker", getEnv("MQTT_BROKER", protocol.DefaultMQTTBroker), "MQTT broker address")
	httpAddrFlag := flag.String("http", getEnv("HTTP_ADDR", protocol.DefaultHTTPAddr), "HTTP server listen address")
	queueTimeoutFlag := flag.Duration("queue-timeout", getDurationEnv("QUEUE_TIMEOUT", protocol.DefaultQueueTimeout), "Maximum time a task can wait in queue for cluster resources")
	queueRetryFlag := flag.Duration("queue-retry", getDurationEnv("QUEUE_RETRY_INTERVAL", protocol.DefaultQueueRetryInterval), "Interval between periodic allocation retries for queued tasks")
	flag.Parse()

	strat := strategy.ResolveStrategy(*strategyFlag)
	log.Printf("[INIT] Dispatcher strategy configured: %s | QueueTimeout: %v | QueueRetry: %v",
		strat.Name(), *queueTimeoutFlag, *queueRetryFlag)

	mqttUser := getEnv("MQTT_USER", protocol.DefaultMQTTUser)
	mqttPass := getEnv("MQTT_PASS", protocol.DefaultMQTTPass)

	var dispatcher *Dispatcher

	opts := mqtt.NewClientOptions().AddBroker(*brokerFlag)
	opts.SetUsername(mqttUser)
	opts.SetPassword(mqttPass)
	opts.SetClientID(defaultDispatcherClientID)
	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(true)
	opts.SetConnectRetryInterval(protocol.MQTTRetryInterval)
	opts.SetKeepAlive(protocol.MQTTKeepAlive)

	opts.SetOnConnectHandler(func(c mqtt.Client) {
		log.Println("[INFO] Dispatcher connected to MQTT broker, subscribing topics...")
		c.Subscribe(protocol.TopicBids, protocol.MQTTQoS, dispatcher.handleBid)
		c.Subscribe(protocol.TopicAck, protocol.MQTTQoS, dispatcher.handleAck)
		c.Subscribe(protocol.TopicResults, protocol.MQTTQoS, dispatcher.handleResult)
		c.Subscribe(protocol.TopicSubmit, protocol.MQTTQoS, dispatcher.handleMQTTRequest)
	})

	opts.SetConnectionLostHandler(func(c mqtt.Client, err error) {
		log.Printf("[WARN] Connection to MQTT broker lost: %v. Reconnecting...", err)
	})

	client := mqtt.NewClient(opts)
	dispatcher = NewDispatcherWithQueue(client, strat, *queueTimeoutFlag, *queueRetryFlag)
	for {
		if token := client.Connect(); token.Wait() && token.Error() != nil {
			log.Printf("[WARN] Initial MQTT connect failed: %v, retrying in %v...", token.Error(), protocol.MQTTRetryInterval)
			time.Sleep(protocol.MQTTRetryInterval)
			continue
		}
		break
	}

	http.HandleFunc(endpointSubmit, dispatcher.handleHTTPSubmit)
	log.Printf("[INFO] Dispatcher daemon listening for HTTP requests on %s and MQTT on %s", *httpAddrFlag, protocol.TopicSubmit)
	if err := http.ListenAndServe(*httpAddrFlag, nil); err != nil {
		log.Fatalf("[FATAL] HTTP server error: %v", err)
	}
}
