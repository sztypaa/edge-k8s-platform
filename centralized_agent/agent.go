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

// Agent monitors cluster resource usage, bids in centralized dispatcher auctions,
// and executes function Pods on Kubernetes.
type Agent struct {
	clusterID      string
	namespace      string
	metricsTimeout time.Duration
	clientset      *kubernetes.Clientset
	reservations   *model.ReservationTracker
	execMu         sync.Mutex
}

// New creates a centralized Agent from [config.Config] and [kubernetes.Clientset].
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

// Run starts [Agent] and connects it to the MQTT broker.
func (a *Agent) Run(broker string) {
	mqttClient := mqtt.NewClient(a.newMQTTClientOptions(broker))
	_ = mqttutil.ConnectWithRetry(context.Background(), mqttClient, protocol.MQTTRetryInterval)
	select {}
}

func (a *Agent) execTopic() string {
	return protocol.TopicExecute(a.clusterID)
}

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

func (a *Agent) runTask(client mqtt.Client, task protocol.TaskCFP) {
	defer a.reservations.Release(task.TaskID)

	res := k8s.RunTask(context.Background(), a.clientset, a.namespace, a.clusterID, protocol.DefaultExecutionTimeout, task)

	if err := mqttutil.PublishJSON(client, protocol.TopicResults, protocol.MQTTQoS, res); err != nil {
		log.Printf("[ERROR] %v", err)
	}
	log.Printf("[COMPLETED] Task %s finished with status %s in %dms", task.TaskID, res.Status, res.DurationMs)
}
