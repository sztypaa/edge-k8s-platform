package agent

import (
	"context"
	"fmt"
	"log"

	"k8s-mqtt-agent/pkg/mqttutil"
	"k8s-mqtt-agent/pkg/protocol"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

const (
	agentClientIDFmt = "cp-agent-%s"
)

// newMQTTClientOptions returns pointer to preconfigured [mqtt.ClientOptions] for given MQTT broker
func (a *Agent) newMQTTClientOptions(broker string) *mqtt.ClientOptions {
	opts := mqtt.NewClientOptions()
	mqttutil.ConfigureBrokerAddress(opts, broker)

	opts.SetClientID(fmt.Sprintf(agentClientIDFmt, a.clusterID))
	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(true)
	opts.SetConnectRetryInterval(protocol.MQTTRetryInterval)
	opts.SetKeepAlive(protocol.MQTTKeepAlive)
	// Handlers publish and wait for PUBACK, with ordered delivery this deadlocks when many messages arrive at once
	opts.SetOrderMatters(false)
	opts.SetOnConnectHandler(a.onConnect)
	opts.SetConnectionLostHandler(a.onConnectionLost)

	return opts
}

// onConnect subscribes client to [protocol.TopicCFP] with [Agent.handleCFP] callback
// and cluster specific topic for task execution defined by [Agent.execTopic] with [Agent.handleExecute] callback
func (a *Agent) onConnect(client mqtt.Client) {
	log.Printf("[INFO] Agent %s connected to MQTT broker, subscribing topics...", a.clusterID)
	subscribeTopic(client, protocol.TopicCFP, a.handleCFP)
	subscribeTopic(client, a.execTopic(), a.handleExecute)
}

// onConnectionLost logs error loss of connection to MQTT broker by client
func (a *Agent) onConnectionLost(_ mqtt.Client, err error) {
	log.Printf("[WARN] Connection to MQTT broker lost: %v. Reconnecting...", err)
}

// connectWithRetry will repeatedly try to connect MQTT client to broker with [protocol.MQTTRetryInterval].
// This function is blocking.
func connectWithRetry(client mqtt.Client) {
	_ = mqttutil.ConnectWithRetry(context.Background(), client, protocol.MQTTRetryInterval)
}

// subscribeTopic subscribes MQTT client to MQTT topic with handler callback to execute when message is published.
// This function is blocking.
func subscribeTopic(client mqtt.Client, topic string, handler mqtt.MessageHandler) {
	if err := mqttutil.SubscribeTopic(client, topic, protocol.MQTTQoS, handler); err != nil {
		log.Printf("[ERROR] Failed to subscribe to %s: %v", topic, err)
	}
}

// publishJSON publishes payload to MQTT topic from given client.
// This function is blocking.
func publishJSON(client mqtt.Client, topic string, payload any) {
	if err := mqttutil.PublishJSON(client, topic, protocol.MQTTQoS, payload); err != nil {
		log.Printf("[ERROR] %v", err)
	}
}
