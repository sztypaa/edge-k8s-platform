package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"k8s-mqtt-agent/distributed_agent"
	"k8s-mqtt-agent/internal/agent"
	"k8s-mqtt-agent/internal/k8s"
)

func main() {
	cfg := agent.LoadConfig()

	clientset, err := k8s.NewClient(cfg.Kubeconfig)
	if err != nil {
		log.Fatalf("[FATAL] %v", err)
	}

	if strings.EqualFold(cfg.AgentMode, agent.AgentModeDecentralized) || strings.EqualFold(cfg.AgentMode, "distributed") {
		dcfg := distributed_agent.LoadConfig()
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		dAgent := distributed_agent.New(dcfg, clientset)
		if err := dAgent.Run(ctx); err != nil {
			log.Fatalf("[FATAL] DRAB agent error: %v", err)
		}
		return
	}

	cpAgent := agent.New(cfg, clientset)
	cpAgent.Run(cfg.MQTTBroker)
}