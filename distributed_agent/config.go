package distributed_agent

import (
	"time"

	"k8s-mqtt-agent/internal/agent"
	"k8s-mqtt-agent/pkg/envutil"
	"k8s-mqtt-agent/pkg/protocol"
)

const (
	defaultMetricsRefreshInterval = 1 * time.Second
	defaultLocalImageCacheTTL     = 30 * time.Second
)

// Config holds configuration for the decentralized DRAB agent.
type Config struct {
	agent.Config

	HTTPAddr               string
	AllowLocalExecution    bool
	BiddingWindow          time.Duration
	RebidWindow            time.Duration
	ClaimWindow            time.Duration
	ClaimTimeout           time.Duration
	QueueTimeout           time.Duration
	ExecutionTimeout       time.Duration
	LeaseGrace             time.Duration
	TombstoneTTL           time.Duration
	BoardTick              time.Duration
	MaxAttempts            int
	MetricsRefreshInterval time.Duration
	LocalImageCacheTTL     time.Duration
}

// LoadConfig loads decentralized agent configuration from environment variables.
func LoadConfig() Config {
	base := agent.LoadConfig()
	return Config{
		Config:                 base,
		HTTPAddr:               envutil.GetEnv("HTTP_ADDR", protocol.DefaultHTTPAddr),
		AllowLocalExecution:    envutil.GetBoolEnv("ALLOW_LOCAL_EXECUTION", true),
		BiddingWindow:          envutil.GetDurationEnv("BIDDING_WINDOW", protocol.DefaultBiddingWindow),
		RebidWindow:            envutil.GetDurationEnv("REBID_WINDOW", protocol.DefaultRebidWindow),
		ClaimWindow:            envutil.GetDurationEnv("CLAIM_WINDOW", protocol.DefaultClaimWindow),
		ClaimTimeout:           envutil.GetDurationEnv("CLAIM_TIMEOUT", protocol.DefaultClaimTimeout),
		QueueTimeout:           envutil.GetDurationEnv("QUEUE_TIMEOUT", protocol.DefaultQueueTimeout),
		ExecutionTimeout:       envutil.GetDurationEnv("EXECUTION_TIMEOUT", protocol.DefaultExecutionTimeout),
		LeaseGrace:             envutil.GetDurationEnv("LEASE_GRACE", protocol.DefaultLeaseGrace),
		TombstoneTTL:           envutil.GetDurationEnv("TOMBSTONE_TTL", protocol.DefaultTombstoneTTL),
		BoardTick:              envutil.GetDurationEnv("BOARD_TICK", protocol.DefaultBoardTick),
		MaxAttempts:            envutil.GetIntEnv("MAX_ATTEMPTS", protocol.DefaultMaxAttempts),
		MetricsRefreshInterval: envutil.GetDurationEnv("METRICS_REFRESH_INTERVAL", defaultMetricsRefreshInterval),
		LocalImageCacheTTL:     envutil.GetDurationEnv("LOCAL_IMAGE_CACHE_TTL", defaultLocalImageCacheTTL),
	}
}

func (c Config) withDefaults() Config {
	if c.ClusterID == "" {
		c.ClusterID = agent.DefaultClusterID
	}
	if c.K8sNamespace == "" {
		c.K8sNamespace = agent.DefaultK8sNamespace
	}
	if c.MetricsTimeout <= 0 {
		c.MetricsTimeout = agent.DefaultMetricsTimeout
	}
	if c.HTTPAddr == "" {
		c.HTTPAddr = protocol.DefaultHTTPAddr
	}
	if c.BiddingWindow <= 0 {
		c.BiddingWindow = protocol.DefaultBiddingWindow
	}
	if c.RebidWindow <= 0 {
		c.RebidWindow = protocol.DefaultRebidWindow
	}
	if c.ClaimWindow <= 0 {
		c.ClaimWindow = protocol.DefaultClaimWindow
	}
	if c.ClaimTimeout <= 0 {
		c.ClaimTimeout = protocol.DefaultClaimTimeout
	}
	if c.QueueTimeout <= 0 {
		c.QueueTimeout = protocol.DefaultQueueTimeout
	}
	if c.ExecutionTimeout <= 0 {
		c.ExecutionTimeout = protocol.DefaultExecutionTimeout
	}
	if c.LeaseGrace <= 0 {
		c.LeaseGrace = protocol.DefaultLeaseGrace
	}
	if c.TombstoneTTL <= 0 {
		c.TombstoneTTL = protocol.DefaultTombstoneTTL
	}
	if c.BoardTick <= 0 {
		c.BoardTick = protocol.DefaultBoardTick
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = protocol.DefaultMaxAttempts
	}
	if c.MetricsRefreshInterval <= 0 {
		c.MetricsRefreshInterval = defaultMetricsRefreshInterval
	}
	if c.LocalImageCacheTTL <= 0 {
		c.LocalImageCacheTTL = defaultLocalImageCacheTTL
	}
	return c
}
