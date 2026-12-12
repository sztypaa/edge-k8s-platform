package k8s

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"k8s-mqtt-agent/internal/model"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	metricsPath = "/apis/metrics.k8s.io/v1beta1/nodes"
	bytesPerMiB = 1024 * 1024
)

// NodeMetricsList contains list of metadata and resource usage in node
type NodeMetricsList struct {
	Items []struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
		Usage corev1.ResourceList `json:"usage"`
	} `json:"items"`
}

// NodeResourceSnapshot stores a single Kubernetes nodes + metrics-server fetch.
type NodeResourceSnapshot struct {
	Nodes     []corev1.Node
	UsageMap  map[string]corev1.ResourceList
	FetchedAt time.Time
}

// FetchNodeResourceSnapshot fetches node list and node resource usage from Kubernetes API once.
func FetchNodeResourceSnapshot(ctx context.Context, clientset *kubernetes.Clientset) (NodeResourceSnapshot, error) {
	nodes, err := clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return NodeResourceSnapshot{}, err
	}

	usageMap, err := fetchNodeUsageMap(ctx, clientset)
	if err != nil {
		return NodeResourceSnapshot{}, err
	}

	return NodeResourceSnapshot{
		Nodes:     nodes.Items,
		UsageMap:  usageMap,
		FetchedAt: time.Now(),
	}, nil
}

// BuildClusterResources computes available [model.ClusterResources] from a snapshot,
// subtracting active local reservations and applying localCached override.
func BuildClusterResources(snap NodeResourceSnapshot, reservations *model.ReservationTracker, targetImage string, localCached bool) model.ClusterResources {
	var totalAvailCPU, totalAvailMem, totalCPU, totalMem int64
	imageCached := localCached

	for _, node := range snap.Nodes {
		allocCPU := node.Status.Allocatable.Cpu().MilliValue()
		allocMem := node.Status.Allocatable.Memory().Value()

		var usedCPU, usedMem int64
		if usage, ok := snap.UsageMap[node.Name]; ok {
			usedCPU = usage.Cpu().MilliValue()
			usedMem = usage.Memory().Value()
		}

		totalAvailCPU += allocCPU - usedCPU
		totalAvailMem += (allocMem - usedMem) / bytesPerMiB
		totalCPU += allocCPU
		totalMem += allocMem / bytesPerMiB

		if !imageCached && IsImageCachedOnNode(node, targetImage) {
			imageCached = true
		}
	}

	var reservedCPU, reservedMem int64
	if reservations != nil {
		reservedCPU, reservedMem = reservations.ReservedTotals()
	}

	return model.ClusterResources{
		AvailCPUMilli: max(int64(0), totalAvailCPU-reservedCPU),
		AvailMemMiB:   max(int64(0), totalAvailMem-reservedMem),
		TotalCPUMilli: totalCPU,
		TotalMemMiB:   totalMem,
		ImageCached:   imageCached,
	}
}

// GetClusterResources calculates available [model.ClusterResources] based on clientset, reservations and targetImage
func GetClusterResources(ctx context.Context, clientset *kubernetes.Clientset, reservations *model.ReservationTracker, targetImage string) (model.ClusterResources, error) {
	snap, err := FetchNodeResourceSnapshot(ctx, clientset)
	if err != nil {
		return model.ClusterResources{}, err
	}
	return BuildClusterResources(snap, reservations, targetImage, false), nil
}

// fetchNodeUsageMap fetches map of resource usages on node
func fetchNodeUsageMap(ctx context.Context, clientset *kubernetes.Clientset) (map[string]corev1.ResourceList, error) {
	rawMetrics, err := clientset.Discovery().RESTClient().Get().AbsPath(metricsPath).DoRaw(ctx)
	if err != nil {
		return nil, err
	}

	var metrics NodeMetricsList
	if err := json.Unmarshal(rawMetrics, &metrics); err != nil {
		return nil, err
	}

	usageMap := make(map[string]corev1.ResourceList, len(metrics.Items))
	for _, item := range metrics.Items {
		usageMap[item.Metadata.Name] = item.Usage
	}
	return usageMap, nil
}

// IsImageCachedOnNode checks whether specified image is already cached on node
func IsImageCachedOnNode(node corev1.Node, targetImage string) bool {
	target := normalizeImage(targetImage)
	for _, img := range node.Status.Images {
		for _, name := range img.Names {
			if normalizeImage(name) == target {
				return true
			}
		}
	}
	return false
}

// normalizeImage returns the full image reference the node reports, e.g. nginx -> docker.io/library/nginx:latest
func normalizeImage(image string) string {
	if !strings.Contains(image, "@") && !strings.Contains(image[strings.LastIndex(image, "/")+1:], ":") {
		image += ":latest"
	}
	registry, _, found := strings.Cut(image, "/")
	switch {
	case !found:
		return "docker.io/library/" + image
	case !strings.ContainsAny(registry, ".:") && registry != "localhost":
		return "docker.io/" + image
	}
	return image
}
