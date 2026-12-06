package main

import (
	"fmt"
	"log"

	"k8s-mqtt-agent/pkg/mqttutil"
	"k8s-mqtt-agent/pkg/protocol"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

const agentClientIDFmt = "cp-agent-%s"

func (a *Agent) newMQTTClientOptions(broker string) *mqtt.ClientOptions {
	opts := mqtt.NewClientOptions()
	mqttutil.ConfigureBrokerAddress(opts, broker)

	opts.SetClientID(fmt.Sprintf(agentClientIDFmt, a.clusterID))
	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(true)
	opts.SetConnectRetryInterval(protocol.MQTTRetryInterval)
	opts.SetKeepAlive(protocol.MQTTKeepAlive)
	// Handlers publish and wait for PUBACK; with ordered delivery this deadlocks when many messages arrive at once.
	opts.SetOrderMatters(false)
	opts.SetOnConnectHandler(a.onConnect)
	opts.SetConnectionLostHandler(a.onConnectionLost)

	return opts
}

func (a *Agent) onConnect(client mqtt.Client) {
	log.Printf("[INFO] Agent %s connected to MQTT broker, subscribing topics...", a.clusterID)
	if err := mqttutil.SubscribeTopic(client, protocol.TopicCFP, protocol.MQTTQoS, a.handleCFP); err != nil {
		log.Printf("[ERROR] Failed to subscribe to %s: %v", protocol.TopicCFP, err)
	}
	if err := mqttutil.SubscribeTopic(client, a.execTopic(), protocol.MQTTQoS, a.handleExecute); err != nil {
		log.Printf("[ERROR] Failed to subscribe to %s: %v", a.execTopic(), err)
	}
}

func (a *Agent) onConnectionLost(_ mqtt.Client, err error) {
	log.Printf("[WARN] Connection to MQTT broker lost: %v. Reconnecting...", err)
}
