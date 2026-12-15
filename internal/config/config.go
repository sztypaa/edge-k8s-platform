package config

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"k8s-mqtt-agent/internal/model"
	"k8s-mqtt-agent/internal/objective"
	"k8s-mqtt-agent/pkg/envutil"
	"k8s-mqtt-agent/pkg/protocol"
)

const (
	DefaultClusterID      = "rpi-1"         // default ID of Kubernetes cluster
	DefaultK8sNamespace   = "default"       // default Kubernetes namespace
	DefaultMetricsTimeout = 3 * time.Second // default timeout for fetching resource metrics
)

// ScoringConfig holds parameters for the auction objective function and Laplace success-rate window.
type ScoringConfig struct {
	Objective          string
	Scale              int64
	WeightCPU          float64
	WeightMem          float64
	WeightImage        float64
	WeightSuccessRate  float64
	WeightLinkQuality  float64
	LinkFactorWired    float64
	LinkFactorWiFi     float64
	LinkFactorUnstable float64
	SuccessWindowSize  int
	LaplaceAlpha       float64
	LaplaceBeta        float64
	HistoryFile        string
}

// DefaultScoringConfig returns the default objective and Laplace window settings.
//
// Defaults:
//   - objective "reliability": Score = Scale * ((1 - w_sr) * BaseNorm + w_sr * SuccessRate),
//     BaseNorm = (0.4*cpu + 0.2*mem + 0.4*cached + 0.2*linkFactor) / 1.2, w_sr = 0.25, Scale = 1000;
//   - link factors: wired 1.0, wifi 0.5, unstable 0.0;
//   - SuccessRate = (s + alpha) / (n + alpha + beta) over the last N = 20 tasks with alpha = 1, beta = 0,
//     so a new cluster starts with the maximum SuccessRate = 1 and only actual faults (Failed, Timeout,
//     FailedToCreate, or disconnect after the best bid) lower it.
//
// Build custom settings from this value rather than from a partial ScoringConfig literal:
// fields left at zero are used as zero weights (see [ScoringConfig.WithDefaults]).
func DefaultScoringConfig() ScoringConfig {
	return ScoringConfig{
		Objective:          objective.DefaultObjective,
		Scale:              objective.DefaultScale,
		WeightCPU:          objective.DefaultWeightCPU,
		WeightMem:          objective.DefaultWeightMem,
		WeightImage:        objective.DefaultWeightImage,
		WeightSuccessRate:  objective.DefaultWeightSuccessRate,
		WeightLinkQuality:  objective.DefaultWeightLinkQuality,
		LinkFactorWired:    objective.DefaultLinkFactorWired,
		LinkFactorWiFi:     objective.DefaultLinkFactorWiFi,
		LinkFactorUnstable: objective.DefaultLinkFactorUnstable,
		SuccessWindowSize:  model.DefaultSuccessWindowSize,
		LaplaceAlpha:       model.DefaultLaplaceAlpha,
		LaplaceBeta:        model.DefaultLaplaceBeta,
	}
}

// WithDefaults returns [DefaultScoringConfig] when s is zero-valued, and normalizes unset positive fields.
func (s ScoringConfig) WithDefaults() ScoringConfig {
	if s == (ScoringConfig{}) {
		return DefaultScoringConfig()
	}
	s.Objective = objective.NormalizeName(s.Objective)
	if s.Scale <= 0 {
		s.Scale = objective.DefaultScale
	}
	if s.SuccessWindowSize <= 0 {
		s.SuccessWindowSize = model.DefaultSuccessWindowSize
	}
	return s
}

// Params returns the [objective.Params] view of s.
func (s ScoringConfig) Params() objective.Params {
	s = s.WithDefaults()
	return objective.Params{
		Scale:             s.Scale,
		WeightCPU:         s.WeightCPU,
		WeightMem:         s.WeightMem,
		WeightImage:       s.WeightImage,
		WeightSuccessRate: s.WeightSuccessRate,
		WeightLinkQuality: s.WeightLinkQuality,
		LinkFactors:       [3]float64{s.LinkFactorWired, s.LinkFactorWiFi, s.LinkFactorUnstable},
	}
}

// Config groups configuration data shared by centralized and distributed agents.
type Config struct {
	ClusterID      string            // ID of Kubernetes cluster
	K8sNamespace   string            // Kubernetes namespace
	MQTTBroker     string            // address of MQTT broker
	Kubeconfig     string            // path to Kubernetes configuration
	MetricsTimeout time.Duration     // specifies timeout for fetching resource metrics
	LinkQuality    model.LinkQuality // static quality of the link to the MQTT broker (0 = wired is best)
	Scoring        ScoringConfig     // objective function and success-rate window parameters
}

// HistoryFileName is the default name of the file storing the last N task outcomes.
const HistoryFileName = "task_history.log"

// DefaultHistoryFile returns the default path of the task history file: task_history.log next to the
// agent binary, i.e. <install_dir>/task_history.log for a deployed agent. If the binary location is
// unknown, it falls back to a per-cluster file in the OS temp directory.
func DefaultHistoryFile(clusterID string) string {
	if exe, err := os.Executable(); err == nil {
		return filepath.Join(filepath.Dir(exe), HistoryFileName)
	}
	if clusterID == "" {
		clusterID = DefaultClusterID
	}
	return filepath.Join(os.TempDir(), fmt.Sprintf("k8s-mqtt-agent-%s-%s", clusterID, HistoryFileName))
}

// LoadConfig returns [Config] initialized from environment variables with default values.
func LoadConfig() Config {
	clusterID := envutil.GetEnv("CLUSTER_ID", DefaultClusterID)
	link, err := model.ParseLinkQuality(envutil.GetEnv("LINK_QUALITY", model.LinkWired.String()))
	if err != nil {
		log.Printf("[WARN] LINK_QUALITY: %v, using %s", err, model.LinkWired)
	}
	return Config{
		ClusterID:      clusterID,
		K8sNamespace:   envutil.GetEnv("K8S_NAMESPACE", DefaultK8sNamespace),
		MQTTBroker:     envutil.GetEnv("MQTT_BROKER", protocol.DefaultMQTTBroker),
		Kubeconfig:     envutil.GetEnv("KUBECONFIG", os.Getenv("HOME")+"/.kube/config"),
		MetricsTimeout: envutil.GetDurationEnv("METRICS_TIMEOUT", DefaultMetricsTimeout),
		LinkQuality:    link,
		Scoring: ScoringConfig{
			Objective:          objective.NormalizeName(envutil.GetEnv("OBJECTIVE_FUNCTION", objective.DefaultObjective)),
			Scale:              envutil.GetInt64Env("SCORE_SCALE", objective.DefaultScale),
			WeightCPU:          envutil.GetNonNegativeFloatEnv("SCORE_WEIGHT_CPU", objective.DefaultWeightCPU),
			WeightMem:          envutil.GetNonNegativeFloatEnv("SCORE_WEIGHT_MEM", objective.DefaultWeightMem),
			WeightImage:        envutil.GetNonNegativeFloatEnv("SCORE_WEIGHT_IMAGE", objective.DefaultWeightImage),
			WeightSuccessRate:  envutil.GetNonNegativeFloatEnv("SCORE_WEIGHT_SUCCESS_RATE", objective.DefaultWeightSuccessRate),
			WeightLinkQuality:  envutil.GetNonNegativeFloatEnv("SCORE_WEIGHT_LINK_QUALITY", objective.DefaultWeightLinkQuality),
			LinkFactorWired:    envutil.GetNonNegativeFloatEnv("SCORE_LINK_FACTOR_WIRED", objective.DefaultLinkFactorWired),
			LinkFactorWiFi:     envutil.GetNonNegativeFloatEnv("SCORE_LINK_FACTOR_WIFI", objective.DefaultLinkFactorWiFi),
			LinkFactorUnstable: envutil.GetNonNegativeFloatEnv("SCORE_LINK_FACTOR_UNSTABLE", objective.DefaultLinkFactorUnstable),
			SuccessWindowSize:  envutil.GetIntEnv("SUCCESS_WINDOW_SIZE", model.DefaultSuccessWindowSize),
			LaplaceAlpha:       envutil.GetNonNegativeFloatEnv("SUCCESS_LAPLACE_ALPHA", model.DefaultLaplaceAlpha),
			LaplaceBeta:        envutil.GetNonNegativeFloatEnv("SUCCESS_LAPLACE_BETA", model.DefaultLaplaceBeta),
			HistoryFile:        envutil.GetEnv("SUCCESS_HISTORY_FILE", DefaultHistoryFile(clusterID)),
		},
	}
}
