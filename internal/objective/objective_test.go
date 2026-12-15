package objective

import (
	"testing"

	"k8s-mqtt-agent/internal/model"
	"k8s-mqtt-agent/pkg/protocol"
)

func TestReliabilityVsLegacyAndCustomFunc(t *testing.T) {
	p := DefaultParams()
	task := protocol.TaskCFP{MinCPUMilli: 500, MinMemMiB: 256}
	hi := model.ClusterResources{AvailCPUMilli: 3000, AvailMemMiB: 3072, TotalCPUMilli: 4000, TotalMemMiB: 4096, SuccessRate: 0.95}
	lo := model.ClusterResources{AvailCPUMilli: 3000, AvailMemMiB: 3072, TotalCPUMilli: 4000, TotalMemMiB: 4096, SuccessRate: 0.15}

	rel, leg := Reliability(p), Legacy(p)
	if rel(hi, task) <= rel(lo, task) {
		t.Fatalf("reliability should prefer higher SuccessRate: %d <= %d", rel(hi, task), rel(lo, task))
	}
	if leg(hi, task) != leg(lo, task) {
		t.Fatalf("legacy should ignore SuccessRate: %d != %d", leg(hi, task), leg(lo, task))
	}

	var custom Func = func(res model.ClusterResources, _ protocol.TaskCFP) int64 { return res.AvailMemMiB }
	if got := custom(hi, task); got != 3072 {
		t.Fatalf("custom Func = %d, want 3072", got)
	}

	norm := Reliability(Params{
		Scale: 1000, WeightCPU: 4, WeightMem: 2, WeightImage: 4,
		WeightLinkQuality: 2, LinkFactors: [3]float64{1.0, 0.5, 0.0}, WeightSuccessRate: 0.4,
	})
	full := model.ClusterResources{
		AvailCPUMilli: 4000, AvailMemMiB: 4096, TotalCPUMilli: 4000, TotalMemMiB: 4096,
		ImageCached: true, SuccessRate: 1.0, LinkQuality: model.LinkWired,
	}
	if got := norm(full, protocol.TaskCFP{}); got != 1000 {
		t.Fatalf("normalized max score = %d, want 1000", got)
	}
}

func TestLinkQualityOrderingAndCustomFactors(t *testing.T) {
	p := DefaultParams()
	p.LinkFactors = [3]float64{1.0, 0.4, 0.1}
	rel, leg := Reliability(p), Legacy(p)
	task := protocol.TaskCFP{MinCPUMilli: 500, MinMemMiB: 256}

	res := func(q model.LinkQuality) model.ClusterResources {
		return model.ClusterResources{
			AvailCPUMilli: 3000, AvailMemMiB: 3072, TotalCPUMilli: 4000, TotalMemMiB: 4096,
			SuccessRate: 0.8, LinkQuality: q,
		}
	}

	sWired := rel(res(model.LinkWired), task)
	sWiFi := rel(res(model.LinkWiFi), task)
	sUnstable := rel(res(model.LinkUnstable), task)
	if !(sWired > sWiFi && sWiFi > sUnstable) {
		t.Fatalf("expected wired > wifi > unstable, got %d, %d, %d", sWired, sWiFi, sUnstable)
	}
	if leg(res(model.LinkWired), task) != leg(res(model.LinkUnstable), task) {
		t.Fatal("legacy objective must ignore LinkQuality")
	}
}
