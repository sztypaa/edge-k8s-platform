package k8s

import (
	"errors"
	"testing"
	"time"

	"k8s-mqtt-agent/internal/model"
	"k8s-mqtt-agent/pkg/protocol"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestBuildClusterResourcesWithReservationsAndLocalCache(t *testing.T) {
	snap := NodeResourceSnapshot{
		Nodes: []corev1.Node{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "rpi-1"},
				Status: corev1.NodeStatus{
					Allocatable: corev1.ResourceList{
						corev1.ResourceCPU:    *resource.NewMilliQuantity(4000, resource.DecimalSI),
						corev1.ResourceMemory: *resource.NewQuantity(4096*bytesPerMiB, resource.BinarySI),
					},
				},
			},
		},
		UsageMap: map[string]corev1.ResourceList{
			"rpi-1": {
				corev1.ResourceCPU:    *resource.NewMilliQuantity(1000, resource.DecimalSI),
				corev1.ResourceMemory: *resource.NewQuantity(1024*bytesPerMiB, resource.BinarySI),
			},
		},
		FetchedAt: time.Now(),
	}

	reservations := model.NewReservationTracker()
	reservations.Reserve(protocol.TaskCFP{
		TaskID:      "t-1",
		MinCPUMilli: 500,
		MinMemMiB:   256,
	})

	withoutLocal := BuildClusterResources(snap, reservations, "nginx:alpine", false)
	if withoutLocal.AvailCPUMilli != 2500 {
		t.Fatalf("expected AvailCPUMilli=2500, got %d", withoutLocal.AvailCPUMilli)
	}
	if withoutLocal.AvailMemMiB != 2816 {
		t.Fatalf("expected AvailMemMiB=2816, got %d", withoutLocal.AvailMemMiB)
	}
	if withoutLocal.ImageCached {
		t.Fatalf("expected ImageCached=false before local cache hit")
	}

	withLocal := BuildClusterResources(snap, reservations, "nginx:alpine", true)
	if !withLocal.ImageCached {
		t.Fatalf("expected ImageCached=true when localCached override is set")
	}
}

func TestResourceCacheMarkImageCachedAndTTL(t *testing.T) {
	cache := NewResourceCache(nil, time.Second, time.Second, 40*time.Millisecond)
	cache.mu.Lock()
	cache.snapshot = NodeResourceSnapshot{
		Nodes: []corev1.Node{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "rpi-1"},
				Status: corev1.NodeStatus{
					Allocatable: corev1.ResourceList{
						corev1.ResourceCPU:    *resource.NewMilliQuantity(2000, resource.DecimalSI),
						corev1.ResourceMemory: *resource.NewQuantity(2048*bytesPerMiB, resource.BinarySI),
					},
				},
			},
		},
		UsageMap:  map[string]corev1.ResourceList{},
		FetchedAt: time.Now(),
	}
	cache.hasSnapshot = true
	cache.mu.Unlock()

	cache.MarkImageCached("nginx")
	res, err := cache.ResourcesForImage(nil, "docker.io/library/nginx:latest")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.ImageCached {
		t.Fatalf("expected normalized image nginx -> docker.io/library/nginx:latest to hit local cache")
	}

	time.Sleep(60 * time.Millisecond)
	resAfterTTL, err := cache.ResourcesForImage(nil, "nginx:latest")
	if err != nil {
		t.Fatalf("unexpected error after TTL: %v", err)
	}
	if resAfterTTL.ImageCached {
		t.Fatalf("expected local image cache entry to expire after TTL")
	}
}

func TestResourceCacheReturnsErrWithoutSnapshot(t *testing.T) {
	cache := NewResourceCache(nil, time.Second, time.Second, 30*time.Second)
	_, err := cache.ResourcesForImage(nil, "nginx:alpine")
	if !errors.Is(err, ErrSnapshotUnavailable) {
		t.Fatalf("expected ErrSnapshotUnavailable when no snapshot exists, got %v", err)
	}
}

func TestResourceCacheDropsLocalOverrideOnceKubeletReportsImage(t *testing.T) {
	cache := NewResourceCache(nil, time.Second, time.Second, 30*time.Second)
	cache.MarkImageCached("nginx:alpine")

	now := time.Now()
	// Simulate kubelet reporting nginx:alpine in node.Status.Images during Refresh cleanup.
	cache.mu.Lock()
	snap := NodeResourceSnapshot{
		Nodes: []corev1.Node{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "rpi-1"},
				Status: corev1.NodeStatus{
					Allocatable: corev1.ResourceList{
						corev1.ResourceCPU:    *resource.NewMilliQuantity(2000, resource.DecimalSI),
						corev1.ResourceMemory: *resource.NewQuantity(2048*bytesPerMiB, resource.BinarySI),
					},
					Images: []corev1.ContainerImage{
						{Names: []string{"docker.io/library/nginx:alpine"}},
					},
				},
			},
		},
		UsageMap:  map[string]corev1.ResourceList{},
		FetchedAt: now,
	}
	cache.snapshot = snap
	cache.hasSnapshot = true
	for img := range cache.localImages {
		for _, node := range snap.Nodes {
			if IsImageCachedOnNode(node, img) {
				delete(cache.localImages, img)
			}
		}
	}
	cache.mu.Unlock()

	if cache.isLocallyCachedLocked("nginx:alpine", now) {
		t.Fatalf("expected local override to be cleared once kubelet confirmed the image")
	}
}
