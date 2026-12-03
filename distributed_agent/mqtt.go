package distributed_agent

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"k8s-mqtt-agent/pkg/mqttutil"
	"k8s-mqtt-agent/pkg/protocol"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

const distributedClientIDFmt = "drab-agent-%s"

// MQTTTransport bridges Paho MQTT with the BoardEngine actor using separated
// non-blocking subscription callbacks and a dedicated publisherLoop.
type MQTTTransport struct {
	cfg    Config
	engine *BoardEngine
	client mqtt.Client
}

// NewMQTTTransport configures a Paho MQTT client with SetOrderMatters(true) and
// CleanSession(true) as specified by the DRAB protocol.
func NewMQTTTransport(cfg Config, engine *BoardEngine) *MQTTTransport {
	t := &MQTTTransport{
		cfg:    cfg,
		engine: engine,
	}

	opts := mqtt.NewClientOptions()
	mqttutil.ConfigureBrokerAddress(opts, cfg.MQTTBroker)
	opts.SetClientID(fmt.Sprintf(distributedClientIDFmt, cfg.ClusterID))
	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(true)
	opts.SetConnectRetryInterval(protocol.MQTTRetryInterval)
	opts.SetKeepAlive(protocol.MQTTKeepAlive)
	opts.SetOrderMatters(true)
	opts.SetCleanSession(true)
	opts.SetOnConnectHandler(t.onConnect)
	opts.SetConnectionLostHandler(t.onConnectionLost)

	t.client = mqtt.NewClient(opts)
	return t
}

// Start launches the publisherLoop and connects to the MQTT broker with retry.
func (t *MQTTTransport) Start(ctx context.Context) error {
	go t.publisherLoop(ctx)
	return mqttutil.ConnectWithRetry(ctx, t.client, protocol.MQTTRetryInterval)
}

// Disconnect gracefully closes the MQTT connection.
func (t *MQTTTransport) Disconnect() {
	if t.client != nil && t.client.IsConnected() {
		t.client.Disconnect(250)
	}
}

func (t *MQTTTransport) onConnect(client mqtt.Client) {
	log.Printf("[INFO] DRAB agent %s connected to MQTT broker, subscribing topics...", t.cfg.ClusterID)
	t.engine.NotifyReset()
	if err := mqttutil.SubscribeTopic(client, protocol.TopicBoardEvents, protocol.MQTTQoS, t.handleBoardEventMsg); err != nil {
		log.Printf("[ERROR] Failed to subscribe to %s: %v", protocol.TopicBoardEvents, err)
		return
	}
	if err := mqttutil.SubscribeTopic(client, protocol.TopicSubmit, protocol.MQTTQoS, t.handleLegacySubmitMsg); err != nil {
		log.Printf("[WARN] Failed to subscribe to %s: %v", protocol.TopicSubmit, err)
	}
	t.engine.NotifyConnected()
}

func (t *MQTTTransport) onConnectionLost(_ mqtt.Client, err error) {
	log.Printf("[WARN] DRAB agent %s lost MQTT connection: %v", t.cfg.ClusterID, err)
	t.engine.NotifyDisconnected()
}

func (t *MQTTTransport) handleBoardEventMsg(_ mqtt.Client, msg mqtt.Message) {
	var ev protocol.BoardEvent
	if err := json.Unmarshal(msg.Payload(), &ev); err != nil {
		log.Printf("[ERROR] Invalid BoardEvent JSON: %v", err)
		return
	}
	t.engine.EnqueueMQTTEvent(ev)
}

func (t *MQTTTransport) handleLegacySubmitMsg(_ mqtt.Client, msg mqtt.Message) {
	var req protocol.TaskCFP
	if err := json.Unmarshal(msg.Payload(), &req); err != nil {
		log.Printf("[ERROR] Invalid legacy submit TaskCFP JSON: %v", err)
		return
	}
	if req.OriginClusterID != "" && req.OriginClusterID != t.cfg.ClusterID {
		return
	}
	if req.OriginClusterID == "" && req.TaskID == "" {
		log.Printf("[WARN] Ignoring legacy MQTT submit without OriginClusterID or TaskID to prevent duplicate execution")
		return
	}
	t.engine.SubmitExternalTask(req)
}

func (t *MQTTTransport) publisherLoop(ctx context.Context) {
	outbox := t.engine.Outbox()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.engine.Done():
			return
		case msg := <-outbox:
			if !t.client.IsConnectionOpen() {
				t.handlePublishFailure(msg, fmt.Errorf("mqtt connection closed"))
				continue
			}
			if err := mqttutil.PublishJSON(t.client, msg.Topic, protocol.MQTTQoS, msg.Event); err != nil {
				t.handlePublishFailure(msg, err)
				continue
			}
			if msg.Event.Type == protocol.EventTaskCompleted && msg.Event.Result != nil {
				if err := mqttutil.PublishJSON(t.client, protocol.TopicResults, protocol.MQTTQoS, msg.Event.Result); err != nil {
					log.Printf("[WARN] Failed to mirror TaskResult to %s: %v", protocol.TopicResults, err)
				}
			}
		}
	}
}

func (t *MQTTTransport) handlePublishFailure(msg OutgoingMessage, err error) {
	if msg.Critical {
		log.Printf("[WARN] Buffering critical event %s (%s) in OfflineOutbox after publish error: %v",
			msg.Event.Type, msg.Event.EventID, err)
		t.engine.BufferOffline(msg.Event)
		return
	}
	log.Printf("[DEBUG] Dropping transient event %s (%s) while offline: %v",
		msg.Event.Type, msg.Event.EventID, err)
}
