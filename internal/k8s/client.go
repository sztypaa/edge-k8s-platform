// package k8s defines API for communication with Kubernetes
package k8s

import (
	"fmt"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// The default limit of client-go (5 requests per second) delays bids and ACKs when many tasks
// are submitted at once, so the dispatcher takes the cluster for unavailable.
const (
	clientQPS   = 100
	clientBurst = 200
)

// NewClient creates [kubernetes.Clientset] according with configuration loaded from kubeconfigPath
func NewClient(kubeconfigPath string) (*kubernetes.Clientset, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfigPath)
		if err != nil {
			return nil, fmt.Errorf("k8s config error: %w", err)
		}
	}

	config.QPS = clientQPS
	config.Burst = clientBurst

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("k8s client error: %w", err)
	}
	return clientset, nil
}
