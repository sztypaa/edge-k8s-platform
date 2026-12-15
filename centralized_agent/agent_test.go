package main

import (
	"testing"

	"k8s-mqtt-agent/internal/config"
	"k8s-mqtt-agent/internal/model"
	"k8s-mqtt-agent/internal/objective"
	"k8s-mqtt-agent/pkg/protocol"
)

func TestAgentObjectiveSwapAndInjection(t *testing.T) {
	res := model.ClusterResources{AvailCPUMilli: 3000, AvailMemMiB: 3072, TotalCPUMilli: 4000, TotalMemMiB: 4096, ImageCached: true}
	task := protocol.TaskCFP{MinCPUMilli: 500, MinMemMiB: 128}

	relAg := New(config.Config{ClusterID: "rpi-1"}, nil)
	res.SuccessRate = relAg.history.SuccessRate()
	baseScore := relAg.objective(res, task)

	relAg.history.Record(false)
	res.SuccessRate = relAg.history.SuccessRate()
	if got := relAg.objective(res, task); got >= baseScore {
		t.Fatalf("reliability score did not drop after failure: %d >= %d", got, baseScore)
	}

	legCfg := config.Config{ClusterID: "rpi-1", Scoring: config.DefaultScoringConfig()}
	legCfg.Scoring.Objective = objective.NameLegacy
	legAg := New(legCfg, nil)
	legAg.history.Record(false)
	res.SuccessRate = legAg.history.SuccessRate()
	if got := legAg.objective(res, task); got <= relAg.objective(res, task) {
		t.Fatalf("legacy (%d) should ignore lowered reliability (%d)", got, relAg.objective(res, task))
	}

	customAg := New(config.Config{ClusterID: "rpi-1"}, nil, WithObjective(func(model.ClusterResources, protocol.TaskCFP) int64 { return 42 }))
	if got := customAg.objective(res, task); got != 42 {
		t.Fatalf("custom objective = %d, want 42", got)
	}
}
