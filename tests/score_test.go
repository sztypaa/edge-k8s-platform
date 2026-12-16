package tests

import (
	"testing"

	"k8s-mqtt-agent/internal/model"
	"k8s-mqtt-agent/internal/objective"
)

func assertResourceObjectiveContract(t *testing.T, score objective.Func) {
	t.Helper()
	task := TaskCFP{MinCPUMilli: 500, MinMemMiB: 256}

	empty := score(model.ClusterResources{AvailCPUMilli: 4000, AvailMemMiB: 4096, TotalCPUMilli: 4000, TotalMemMiB: 4096, SuccessRate: 0.8}, task)
	cached := score(model.ClusterResources{AvailCPUMilli: 2000, AvailMemMiB: 2048, TotalCPUMilli: 4000, TotalMemMiB: 4096, ImageCached: true, SuccessRate: 0.8}, task)
	if cached <= empty {
		t.Errorf("half-loaded cluster with cached image (%d) should beat empty cluster without it (%d)", cached, empty)
	}

	almostFull := score(model.ClusterResources{AvailCPUMilli: 600, AvailMemMiB: 300, TotalCPUMilli: 4000, TotalMemMiB: 4096, ImageCached: true, SuccessRate: 0.8}, task)
	if almostFull >= empty {
		t.Errorf("almost full cluster with cached image (%d) should lose to empty cluster (%d)", almostFull, empty)
	}

	rpi := score(model.ClusterResources{AvailCPUMilli: 2000, AvailMemMiB: 2048, TotalCPUMilli: 4000, TotalMemMiB: 4096, SuccessRate: 0.8}, task)
	vm := score(model.ClusterResources{AvailCPUMilli: 2000, AvailMemMiB: 2048, TotalCPUMilli: 8000, TotalMemMiB: 16384, SuccessRate: 0.8}, task)
	if rpi <= vm {
		t.Errorf("same free resources are a bigger share of a smaller cluster: rpi=%d vm=%d", rpi, vm)
	}

	if got := score(model.ClusterResources{AvailCPUMilli: 4000, AvailMemMiB: 4096, ImageCached: true, SuccessRate: 1.0}, task); got != 0 {
		t.Errorf("missing totals should give score 0, got %d", got)
	}
}

func TestBuiltInObjectivesSatisfyResourceContract(t *testing.T) {
	p := objective.DefaultParams()
	for _, name := range []string{objective.NameReliability, objective.NameLegacy} {
		t.Run(name, func(t *testing.T) {
			fn, err := objective.Parse(name, p)
			if err != nil {
				t.Fatal(err)
			}
			assertResourceObjectiveContract(t, fn)
		})
	}
}

func TestDefaultObjectivePrefersHigherSuccessRate(t *testing.T) {
	score := objective.Resolve("", objective.DefaultParams())
	task := TaskCFP{MinCPUMilli: 500, MinMemMiB: 256}
	healthy := score(model.ClusterResources{AvailCPUMilli: 4000, AvailMemMiB: 4096, TotalCPUMilli: 4000, TotalMemMiB: 4096, SuccessRate: 0.9}, task)
	degradedCached := score(model.ClusterResources{AvailCPUMilli: 2000, AvailMemMiB: 2048, TotalCPUMilli: 4000, TotalMemMiB: 4096, ImageCached: true, SuccessRate: 0.1}, task)
	if healthy <= degradedCached {
		t.Errorf("healthy uncached cluster (%d) should overtake degraded cached cluster (%d)", healthy, degradedCached)
	}
}
