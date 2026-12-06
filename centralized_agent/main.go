package main

import (
	"log"

	"k8s-mqtt-agent/internal/config"
	"k8s-mqtt-agent/internal/k8s"
)

func main() {
	cfg := config.LoadConfig()

	clientset, err := k8s.NewClient(cfg.Kubeconfig)
	if err != nil {
		log.Fatalf("[FATAL] %v", err)
	}

	cpAgent := New(cfg, clientset)
	cpAgent.Run(cfg.MQTTBroker)
}
