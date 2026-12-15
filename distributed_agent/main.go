package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"k8s-mqtt-agent/internal/k8s"
)

func main() {
	cfg := LoadConfig()

	clientset, err := k8s.NewClient(cfg.Kubeconfig)
	if err != nil {
		log.Fatalf("[FATAL] %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Custom objective can be injected via New(cfg, clientset, WithObjective(myFn))
	dAgent := New(cfg, clientset)
	if err := dAgent.Run(ctx); err != nil {
		log.Fatalf("[FATAL] DRAB agent error: %v", err)
	}
}
