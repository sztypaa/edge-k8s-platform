package k8s

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"k8s-mqtt-agent/internal/model"

	"k8s.io/client-go/kubernetes"
)

// ErrSnapshotUnavailable indicates that the initial background K8s metrics fetch has not completed yet.
var ErrSnapshotUnavailable = errors.New("k8s resource snapshot not yet available")

// ResourceCache maintains a periodically refreshed Kubernetes node snapshot and
// a short-lived local cache of recently executed container images so actors can
// compute bids without blocking on Kubernetes REST calls or kubelet status lag.
type ResourceCache struct {
	clientset       *kubernetes.Clientset
	refreshInterval time.Duration
	fetchTimeout    time.Duration
	localImageTTL   time.Duration

	mu          sync.RWMutex
	snapshot    NodeResourceSnapshot
	hasSnapshot bool
	localImages map[string]time.Time
}

// NewResourceCache creates a ResourceCache backed by clientset.
func NewResourceCache(clientset *kubernetes.Clientset, refreshInterval, fetchTimeout, localImageTTL time.Duration) *ResourceCache {
	if refreshInterval <= 0 {
		refreshInterval = 1 * time.Second
	}
	if fetchTimeout <= 0 {
		fetchTimeout = 3 * time.Second
	}
	if localImageTTL <= 0 {
		localImageTTL = 2 * time.Minute
	}
	return &ResourceCache{
		clientset:       clientset,
		refreshInterval: refreshInterval,
		fetchTimeout:    fetchTimeout,
		localImageTTL:   localImageTTL,
		localImages:     make(map[string]time.Time),
	}
}

// Start performs an initial best-effort snapshot fetch and launches a background
// refresh loop until ctx is cancelled.
func (c *ResourceCache) Start(ctx context.Context) {
	if c.clientset == nil {
		return
	}
	_ = c.Refresh(ctx)

	go func() {
		ticker := time.NewTicker(c.refreshInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := c.Refresh(ctx); err != nil && ctx.Err() == nil {
					log.Printf("[WARN] K8s metrics cache refresh failed: %v", err)
				}
			}
		}
	}()
}

// Refresh updates the cached node snapshot and prunes expired local image entries.
func (c *ResourceCache) Refresh(ctx context.Context) error {
	if c.clientset == nil {
		return nil
	}
	fetchCtx, cancel := context.WithTimeout(ctx, c.fetchTimeout)
	defer cancel()

	snap, err := FetchNodeResourceSnapshot(fetchCtx, c.clientset)
	if err != nil {
		return err
	}

	now := time.Now()
	c.mu.Lock()
	c.snapshot = snap
	c.hasSnapshot = true
	for img, expiresAt := range c.localImages {
		if !now.Before(expiresAt) {
			delete(c.localImages, img)
			continue
		}
		for _, node := range snap.Nodes {
			if IsImageCachedOnNode(node, img) {
				delete(c.localImages, img)
				break
			}
		}
	}
	c.mu.Unlock()
	return nil
}

// MarkImageCached records image as locally present so subsequent bids reflect
// warm-start cache immediately before kubelet updates node.Status.Images.
func (c *ResourceCache) MarkImageCached(image string) {
	if image == "" {
		return
	}
	norm := normalizeImage(image)
	c.mu.Lock()
	c.localImages[norm] = time.Now().Add(c.localImageTTL)
	c.mu.Unlock()
}

// ResourcesForImage returns cluster resources computed from the cached snapshot,
// active reservations, and local image cache without blocking on K8s API calls.
func (c *ResourceCache) ResourcesForImage(reservations *model.ReservationTracker, image string) (model.ClusterResources, error) {
	c.mu.RLock()
	has := c.hasSnapshot
	snap := c.snapshot
	localCached := c.isLocallyCachedLocked(image, time.Now())
	c.mu.RUnlock()

	if !has {
		return model.ClusterResources{}, ErrSnapshotUnavailable
	}

	return BuildClusterResources(snap, reservations, image, localCached), nil
}

func (c *ResourceCache) isLocallyCachedLocked(image string, now time.Time) bool {
	if image == "" {
		return false
	}
	expiresAt, ok := c.localImages[normalizeImage(image)]
	return ok && now.Before(expiresAt)
}
