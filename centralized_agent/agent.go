// Centralized agent defines agent that runs in each Kubernetes cluster.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"k8s-mqtt-agent/internal/config"
	"k8s-mqtt-agent/internal/k8s"
	"k8s-mqtt-agent/internal/model"
	"k8s-mqtt-agent/pkg/mqttutil"
	"k8s-mqtt-agent/pkg/protocol"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"k8s.io/client-go/kubernetes"
)

// Agent is responsible for monitoring resource usage on cluster, executing function pods
// and communication with MQTT broker
type Agent struct {
	clusterID      string                    // ID of Kubernetes cluster
	namespace      string                    // Kubernetes namespace
	metricsTimeout time.Duration             // specifies timeout for fetching resource metrics
	clientset      *kubernetes.Clientset     // set of clients for Kubernetes group
	reservations   *model.ReservationTracker // used for keeping track of resource reservation by tasks accepted by Agent
	execMu         sync.Mutex                // execution mutex
}

// New creates agent based on [config.Config] and [kubernetes.Clientset].
// If cfg.MetricsTimeout is below or equal to 0 then [config.DefaultMetricsTimeout] is used.
// If cfg.K8sNamespace is empty string then [config.DefaultK8sNamespace] is used.
func New(cfg config.Config, clientset *kubernetes.Clientset) *Agent {
	timeout := cfg.MetricsTimeout
	if timeout <= 0 {
		timeout = config.DefaultMetricsTimeout
	}
	ns := cfg.K8sNamespace
	if ns == "" {
		ns = config.DefaultK8sNamespace
	}
	return &Agent{
		clusterID:      cfg.ClusterID,
		namespace:      ns,
		metricsTimeout: timeout,
		clientset:      clientset,
		reservations:   model.NewReservationTracker(),
	}
}

// Run starts [Agent] and connects it to MQTT broker.
func (a *Agent) Run(broker string) {
	mqttClient := mqtt.NewClient(a.newMQTTClientOptions(broker))
	_ = mqttutil.ConnectWithRetry(context.Background(), mqttClient, protocol.MQTTRetryInterval)
	select {}
}

// execTopic returns MQTT topic used to dispatch task to cluster specified by [Agent.clusterID]
func (a *Agent) execTopic() string {
	return protocol.TopicExecute(a.clusterID)
}

// handleCFP describes callback for [protocol.TopicCFP].
// If cluster has sufficient resources [protocol.BidPayload] gets published to [protocol.TopicBids]
func (a *Agent) handleCFP(client mqtt.Client, msg mqtt.Message) {
	var cfp protocol.TaskCFP
	if err := json.Unmarshal(msg.Payload(), &cfp); err != nil {
		log.Printf("[ERROR] Invalid CFP payload: %v", err)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), a.metricsTimeout)
	defer cancel()

	res, err := k8s.GetClusterResources(ctx, a.clientset, a.reservations, cfp.Image)
	if err != nil {
		log.Printf("[ERROR] Failed to read cluster metrics: %v", err)
		return
	}

	if !res.CanFit(cfp) {
		log.Printf("[BID SKIPPED] Task %s: insufficient resources (Avail CPU: %dm, Mem: %dMiB)",
			cfp.TaskID, res.AvailCPUMilli, res.AvailMemMiB)
		return
	}

	bid := protocol.BidPayload{
		TaskID:        cfp.TaskID,
		ClusterID:     a.clusterID,
		AvailCPUMilli: res.AvailCPUMilli,
		AvailMemMiB:   res.AvailMemMiB,
		TotalCPUMilli: res.TotalCPUMilli,
		TotalMemMiB:   res.TotalMemMiB,
		ImageCached:   res.ImageCached,
		Score:         res.CalculateScore(cfp),
	}

	if err := mqttutil.PublishJSON(client, protocol.TopicBids, protocol.MQTTQoS, bid); err != nil {
		log.Printf("[ERROR] %v", err)
		return
	}
	log.Printf("[BID SENT] Task: %s | AvailCPU: %d/%dm | AvailMem: %d/%dMiB | Cached: %v | Score: %d",
		cfp.TaskID, res.AvailCPUMilli, res.TotalCPUMilli, res.AvailMemMiB, res.TotalMemMiB, res.ImageCached, bid.Score)
}

// handleExecute defines callback for topic specified in [Agent.execTopic]
// If [Agent.tryAcceptAndReserve] finishes with success [protocol.AckPayload] is published to [protocol.TopicAck]
// and goroutine for [Agent.runTask] is started
func (a *Agent) handleExecute(client mqtt.Client, msg mqtt.Message) {
	var task protocol.TaskCFP
	if err := json.Unmarshal(msg.Payload(), &task); err != nil {
		log.Printf("[ERROR] Invalid execute payload: %v", err)
		return
	}

	accepted, reason := a.tryAcceptAndReserve(task)
	if !accepted {
		ack := protocol.AckPayload{
			TaskID:    task.TaskID,
			ClusterID: a.clusterID,
			Status:    protocol.AckStatusResigned,
			Reason:    reason,
		}
		if err := mqttutil.PublishJSON(client, protocol.TopicAck, protocol.MQTTQoS, ack); err != nil {
			log.Printf("[ERROR] %v", err)
		}
		log.Printf("[TASK RESIGNED] Task %s rejected by %s: %s", task.TaskID, a.clusterID, reason)
		return
	}

	ack := protocol.AckPayload{
		TaskID:    task.TaskID,
		ClusterID: a.clusterID,
		Status:    protocol.AckStatusAccepted,
	}
	if err := mqttutil.PublishJSON(client, protocol.TopicAck, protocol.MQTTQoS, ack); err != nil {
		log.Printf("[ERROR] %v", err)
	}
	log.Printf("[EXECUTING] Task %s accepted (ACK) by %s (reserved %dm CPU, %dMiB Mem). Spawning pod...",
		task.TaskID, a.clusterID, task.MinCPUMilli, task.MinMemMiB)

	go a.runTask(client, task)
}

// tryAcceptAndReserve attempts to reserve task based on current resources in cluster.
// Returns success flag and reason for failure
func (a *Agent) tryAcceptAndReserve(task protocol.TaskCFP) (bool, string) {
	a.execMu.Lock()
	defer a.execMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), a.metricsTimeout)
	defer cancel()

	res, err := k8s.GetClusterResources(ctx, a.clientset, a.reservations, task.Image)
	if err != nil {
		log.Printf("[ERROR] Failed to verify cluster resources before executing %s: %v", task.TaskID, err)
		return false, fmt.Sprintf("metrics read error: %v", err)
	}

	return a.reservations.ReserveIfFits(res, task)
}

// runTask executes function pod and publishes [protocol.TaskResult] to [protocol.TopicResults]
func (a *Agent) runTask(client mqtt.Client, task protocol.TaskCFP) {
	defer a.reservations.Release(task.TaskID)

	res := k8s.RunTask(context.Background(), a.clientset, a.namespace, a.clusterID, protocol.DefaultExecutionTimeout, task)

	if err := mqttutil.PublishJSON(client, protocol.TopicResults, protocol.MQTTQoS, res); err != nil {
		log.Printf("[ERROR] %v", err)
	}
	log.Printf("[COMPLETED] Task %s finished with status %s in %dms", task.TaskID, res.Status, res.DurationMs)
}
