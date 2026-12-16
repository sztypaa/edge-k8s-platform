package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"time"

	"k8s-mqtt-agent/internal/k8s"
	"k8s-mqtt-agent/internal/objective"
	"k8s-mqtt-agent/pkg/protocol"

	"k8s.io/client-go/kubernetes"
)

// Option customizes a decentralized DRAB [Agent] or [BoardEngine] (e.g. injecting a custom objective function).
type Option func(*BoardEngine)

// WithObjective overrides the configured objective function with fn.
func WithObjective(fn objective.Func) Option {
	return func(b *BoardEngine) {
		if fn != nil {
			b.objective = fn
		}
	}
}

type k8sPodExecutor struct {
	clientset        *kubernetes.Clientset
	namespace        string
	clusterID        string
	executionTimeout time.Duration
}

func (e k8sPodExecutor) Execute(ctx context.Context, task protocol.TaskCFP) protocol.TaskResult {
	return k8s.RunTask(ctx, e.clientset, e.namespace, e.clusterID, e.executionTimeout, task)
}

// Agent wires the K8s resource cache, BoardEngine actor, MQTT transport, and HTTP submit server.
type Agent struct {
	cfg        Config
	cache      *k8s.ResourceCache
	engine     *BoardEngine
	transport  *MQTTTransport
	httpServer *http.Server
}

// New constructs a decentralized DRAB Agent backed by clientset and optional [Option] overrides.
func New(cfg Config, clientset *kubernetes.Clientset, opts ...Option) *Agent {
	cfg = cfg.withDefaults()
	cache := k8s.NewResourceCache(clientset, cfg.MetricsRefreshInterval, cfg.MetricsTimeout, cfg.LocalImageCacheTTL)
	executor := k8sPodExecutor{
		clientset:        clientset,
		namespace:        cfg.K8sNamespace,
		clusterID:        cfg.ClusterID,
		executionTimeout: cfg.ExecutionTimeout,
	}
	engine := NewBoardEngine(cfg, cache, executor, opts...)
	transport := NewMQTTTransport(cfg, engine)

	mux := http.NewServeMux()
	mux.HandleFunc(protocol.EndpointSubmit, protocol.NewSubmitHTTPHandler(engine.SubmitTask))
	httpServer := &http.Server{
		Addr:    cfg.HTTPAddr,
		Handler: mux,
	}

	return &Agent{
		cfg:        cfg,
		cache:      cache,
		engine:     engine,
		transport:  transport,
		httpServer: httpServer,
	}
}

// Run starts the K8s resource cache, BoardEngine loop, MQTT transport, and HTTP /submit endpoint,
// blocking until ctx is cancelled or the HTTP server fails unexpectedly.
func (a *Agent) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	a.cache.Start(runCtx)
	go a.engine.Run(runCtx)

	if err := a.transport.Start(runCtx); err != nil {
		return err
	}
	defer a.transport.Disconnect()

	errCh := make(chan error, 1)
	go func() {
		log.Printf("[INFO] DRAB agent %s listening for HTTP %s on %s (link quality: %s)",
			a.cfg.ClusterID, protocol.EndpointSubmit, a.cfg.HTTPAddr, a.cfg.LinkQuality)
		if err := a.httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = a.httpServer.Shutdown(shutdownCtx)
		return nil
	case err := <-errCh:
		return err
	}
}
