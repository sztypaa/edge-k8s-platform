package config

import (
	"os"
	"time"

	"k8s-mqtt-agent/pkg/envutil"
	"k8s-mqtt-agent/pkg/protocol"
)

const (
	DefaultClusterID      = "rpi-1"         // default ID of Kubernetes cluster
	DefaultK8sNamespace   = "default"       // default Kubernetes namespace
	DefaultMetricsTimeout = 3 * time.Second // default timeout for fetching resource metrics
)

// Config groups common agent configuration shared by centralized and distributed agents.
type Config struct {
	ClusterID      string        // ID of Kubernetes cluster
	K8sNamespace   string        // Kubernetes namespace
	MQTTBroker     string        // address of MQTT broker
	Kubeconfig     string        // path to Kubernetes configuration
	MetricsTimeout time.Duration // specifies timeout for fetching resource metrics
}

// LoadConfig returns [Config] initialized from environment variables with defaults.
func LoadConfig() Config {
	return Config{
		ClusterID:      envutil.GetEnv("CLUSTER_ID", DefaultClusterID),
		K8sNamespace:   envutil.GetEnv("K8S_NAMESPACE", DefaultK8sNamespace),
		MQTTBroker:     envutil.GetEnv("MQTT_BROKER", protocol.DefaultMQTTBroker),
		Kubeconfig:     envutil.GetEnv("KUBECONFIG", os.Getenv("HOME")+"/.kube/config"),
		MetricsTimeout: envutil.GetDurationEnv("METRICS_TIMEOUT", DefaultMetricsTimeout),
	}
}
