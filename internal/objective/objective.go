// Package objective provides pluggable auction objective functions for scoring candidate clusters.
package objective

import (
	"fmt"
	"log"
	"strings"

	"k8s-mqtt-agent/internal/model"
	"k8s-mqtt-agent/pkg/protocol"
)

const (
	NameReliability = "reliability"
	NameLegacy      = "legacy"

	DefaultObjective         = NameReliability
	DefaultScale             = int64(1000)
	DefaultWeightCPU         = 0.4
	DefaultWeightMem         = 0.2
	DefaultWeightImage       = 0.4
	DefaultWeightSuccessRate = 0.25
	DefaultWeightLinkQuality = 0.2

	// Default link factors in [0, 1] for model.LinkWired, LinkWiFi and LinkUnstable.
	DefaultLinkFactorWired    = 1.0
	DefaultLinkFactorWiFi     = 0.5
	DefaultLinkFactorUnstable = 0.0
)

// Params holds weights and scale used by the built-in objective functions.
type Params struct {
	Scale             int64
	WeightCPU         float64
	WeightMem         float64
	WeightImage       float64
	WeightSuccessRate float64
	WeightLinkQuality float64
	LinkFactors       [3]float64 // indexed by model.LinkQuality
}

// DefaultParams returns the default objective weights and scale.
func DefaultParams() Params {
	return Params{
		Scale:             DefaultScale,
		WeightCPU:         DefaultWeightCPU,
		WeightMem:         DefaultWeightMem,
		WeightImage:       DefaultWeightImage,
		WeightSuccessRate: DefaultWeightSuccessRate,
		WeightLinkQuality: DefaultWeightLinkQuality,
		LinkFactors:       [3]float64{DefaultLinkFactorWired, DefaultLinkFactorWiFi, DefaultLinkFactorUnstable},
	}
}

// Func scores how suitable a cluster is for executing a task (higher is better).
// Any user-defined Go function with this signature can be injected directly into an agent.
type Func func(res model.ClusterResources, task protocol.TaskCFP) int64

// Reliability returns the default normalized linear objective combining resources, image cache,
// link quality, and SuccessRate.
func Reliability(p Params) Func {
	scale := max(p.Scale, 1)
	return func(res model.ClusterResources, task protocol.TaskCFP) int64 {
		if res.TotalCPUMilli <= 0 || res.TotalMemMiB <= 0 {
			return 0
		}
		rawBase := rawResourceScore(res, task, p) + p.WeightLinkQuality*linkFactor(res.LinkQuality, p)
		resWeightSum := p.WeightCPU + p.WeightMem + p.WeightImage + p.WeightLinkQuality
		baseNorm := 0.0
		if resWeightSum > 0 {
			baseNorm = clamp01(rawBase / resWeightSum)
		}
		wSR := clamp01(p.WeightSuccessRate)
		combined := (1-wSR)*baseNorm + wSR*clamp01(res.SuccessRate)
		return int64(combined * float64(scale))
	}
}

// Legacy returns the original objective function using only CPU, memory, and image cache.
func Legacy(p Params) Func {
	scale := max(p.Scale, 1)
	return func(res model.ClusterResources, task protocol.TaskCFP) int64 {
		if res.TotalCPUMilli <= 0 || res.TotalMemMiB <= 0 {
			return 0
		}
		return int64(rawResourceScore(res, task, p) * float64(scale))
	}
}

func rawResourceScore(res model.ClusterResources, task protocol.TaskCFP, p Params) float64 {
	cpuRatio := clamp01(float64(res.AvailCPUMilli-task.MinCPUMilli) / float64(res.TotalCPUMilli))
	memRatio := clamp01(float64(res.AvailMemMiB-task.MinMemMiB) / float64(res.TotalMemMiB))
	score := p.WeightCPU*cpuRatio + p.WeightMem*memRatio
	if res.ImageCached {
		score += p.WeightImage
	}
	return score
}

func linkFactor(q model.LinkQuality, p Params) float64 {
	if int(q) < len(p.LinkFactors) {
		return clamp01(p.LinkFactors[q])
	}
	return 0
}

// NormalizeName resolves aliases and lowercases an objective identifier.
func NormalizeName(name string) string {
	switch s := strings.ToLower(strings.TrimSpace(name)); s {
	case "", "default", "success_rate":
		return NameReliability
	case "resources":
		return NameLegacy
	default:
		return s
	}
}

// Parse returns the built-in [Func] for name ("reliability" or "legacy") or an error if unknown.
func Parse(name string, p Params) (Func, error) {
	switch NormalizeName(name) {
	case NameReliability:
		return Reliability(p), nil
	case NameLegacy:
		return Legacy(p), nil
	default:
		return nil, fmt.Errorf("unknown objective %q (expected %s or %s)", name, NameReliability, NameLegacy)
	}
}

// Resolve returns the built-in [Func] for name, falling back to [Reliability] if unknown.
func Resolve(name string, p Params) Func {
	fn, err := Parse(name, p)
	if err != nil {
		log.Printf("[WARN] %v; falling back to %q", err, DefaultObjective)
		return Reliability(p)
	}
	return fn
}

func clamp01(v float64) float64 {
	return min(max(v, 0), 1)
}
