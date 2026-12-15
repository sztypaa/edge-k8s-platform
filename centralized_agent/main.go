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

	// Custom objective can be injected via New(cfg, clientset, WithObjective(myFn))
	cpAgent := New(cfg, clientset)
	cpAgent.Run(cfg.MQTTBroker)
}
