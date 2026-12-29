package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"

	"sigs.k8s.io/yaml"

	"k8s-mqtt-agent/internal/config"
	"k8s-mqtt-agent/internal/model"
	"k8s-mqtt-agent/internal/objective"
	"k8s-mqtt-agent/pkg/protocol"
)

const (
	// ModeCentralized runs centralized_agent with the dispatcher (Stage I),
	// ModeDistributed runs distributed_agent without the dispatcher (Stage II, DRAB).
	ModeCentralized = "centralized"
	ModeDistributed = "distributed"

	defaultArch       = "arm64"
	defaultSSHUser    = "pi"
	defaultInstallDir = "/home/pi/work/rpi-deploy"
	defaultKubeconfig = "/etc/rancher/k3s/k3s.yaml"

	// distributed_agent/config.go uses the same literal default
	defaultAllowLocalExecution = true
)

// programs maps a mode to the package of its agent program.
var programs = map[string]string{
	ModeCentralized: "centralized_agent",
	ModeDistributed: "distributed_agent",
}

var (
	clusterIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)
	validArchs       = map[string]bool{"arm64": true, "amd64": true, "arm": true}
	validStrategies  = map[string]bool{protocol.StrategyRankingFallback: true, protocol.StrategyReauction: true}
)

// Duration is a time.Duration written as a string ("250ms", "2m") in YAML/JSON.
type Duration time.Duration

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string like \"250ms\" or \"2m\", got %s", b)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q", s)
	}
	*d = Duration(v)
	return nil
}

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(d.String())
}

func (d Duration) String() string {
	return time.Duration(d).String()
}

type Broker struct {
	Host     string `json:"host"`
	Port     int    `json:"port"`
	User     string `json:"user"`
	Password string `json:"password"`
}

type Dispatcher struct {
	Arch               string   `json:"arch"`
	Strategy           string   `json:"strategy"`
	HTTPAddr           string   `json:"http_addr"`
	BiddingWindow      Duration `json:"bidding_window"`
	QueueTimeout       Duration `json:"queue_timeout"`
	QueueRetryInterval Duration `json:"queue_retry_interval"`
}

// DRAB holds parameters used only by distributed agents.
type DRAB struct {
	HTTPAddr               string   `json:"http_addr"`
	AllowLocalExecution    bool     `json:"allow_local_execution"`
	BiddingWindow          Duration `json:"bidding_window"`
	RebidWindow            Duration `json:"rebid_window"`
	ClaimWindow            Duration `json:"claim_window"`
	ClaimTimeout           Duration `json:"claim_timeout"`
	QueueTimeout           Duration `json:"queue_timeout"`
	ExecutionTimeout       Duration `json:"execution_timeout"`
	LeaseGrace             Duration `json:"lease_grace"`
	TombstoneTTL           Duration `json:"tombstone_ttl"`
	BoardTick              Duration `json:"board_tick"`
	MaxAttempts            int      `json:"max_attempts"`
	MetricsRefreshInterval Duration `json:"metrics_refresh_interval"`
	LocalImageCacheTTL     Duration `json:"local_image_cache_ttl"`
}

// LinkQualitySpec accepts either a string ("wired", "wifi", "unstable") or number (0, 1, 2) in YAML/JSON.
type LinkQualitySpec string

func (q *LinkQualitySpec) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		*q = LinkQualitySpec(s)
		return nil
	}
	var n int
	if err := json.Unmarshal(b, &n); err == nil {
		*q = LinkQualitySpec(strconv.Itoa(n))
		return nil
	}
	return fmt.Errorf("link_quality must be 0..2 or wired/wifi/unstable, got %s", b)
}

// Scoring holds parameters of the auction objective function and the Laplace-smoothed success-rate window.
type Scoring struct {
	Objective          string  `json:"objective"`
	Scale              int64   `json:"scale"`
	WeightCPU          float64 `json:"weight_cpu"`
	WeightMem          float64 `json:"weight_mem"`
	WeightImage        float64 `json:"weight_image"`
	WeightSuccessRate  float64 `json:"weight_success_rate"`
	WeightLinkQuality  float64 `json:"weight_link_quality"`
	LinkFactorWired    float64 `json:"link_factor_wired"`
	LinkFactorWiFi     float64 `json:"link_factor_wifi"`
	LinkFactorUnstable float64 `json:"link_factor_unstable"`
	SuccessWindowSize  int     `json:"success_window_size"`
	LaplaceAlpha       float64 `json:"laplace_alpha"`
	LaplaceBeta        float64 `json:"laplace_beta"`
	HistoryFile        string  `json:"history_file,omitempty"`
}

type Agent struct {
	Namespace      string   `json:"namespace"`
	Kubeconfig     string   `json:"kubeconfig"`
	MetricsTimeout Duration `json:"metrics_timeout"`
	InstallDir     string   `json:"install_dir"`
	Scoring        Scoring  `json:"scoring"`
	DRAB           DRAB     `json:"drab"`
}

type Cluster struct {
	ID          string          `json:"id"`
	Host        string          `json:"host,omitempty"`
	SSHUser     string          `json:"ssh_user"`
	Arch        string          `json:"arch"`
	Mode        string          `json:"mode"`
	LinkQuality LinkQualitySpec `json:"link_quality"`
	Agent       Agent           `json:"agent"`
}

type Config struct {
	Mode       string     `json:"mode"`
	Broker     Broker     `json:"broker"`
	Dispatcher Dispatcher `json:"dispatcher"`
	Agent      Agent      `json:"agent"`
	Clusters   []Cluster  `json:"clusters"`
}

// fileConfig mirrors Config, but keeps clusters raw so that each one can be decoded
// on top of the global agent settings.
type fileConfig struct {
	Mode       string            `json:"mode"`
	Broker     Broker            `json:"broker"`
	Dispatcher Dispatcher        `json:"dispatcher"`
	Agent      Agent             `json:"agent"`
	Clusters   []json.RawMessage `json:"clusters"`
}

// Defaults returns the configuration the programs use when nothing is set.
func Defaults() Config {
	host, port := splitBroker(protocol.DefaultMQTTBroker)
	return Config{
		Mode: ModeDistributed,
		Broker: Broker{
			Host:     host,
			Port:     port,
			User:     protocol.DefaultMQTTUser,
			Password: protocol.DefaultMQTTPass,
		},
		Dispatcher: Dispatcher{
			Arch:               "amd64",
			Strategy:           protocol.DefaultStrategy,
			HTTPAddr:           protocol.DefaultHTTPAddr,
			BiddingWindow:      Duration(protocol.DefaultBiddingDuration),
			QueueTimeout:       Duration(protocol.DefaultQueueTimeout),
			QueueRetryInterval: Duration(protocol.DefaultQueueRetryInterval),
		},
		Agent: Agent{
			Namespace:      config.DefaultK8sNamespace,
			Kubeconfig:     defaultKubeconfig,
			MetricsTimeout: Duration(config.DefaultMetricsTimeout),
			InstallDir:     defaultInstallDir,
			Scoring: Scoring{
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
			},
			DRAB: DRAB{
				HTTPAddr:               protocol.DefaultHTTPAddr,
				AllowLocalExecution:    defaultAllowLocalExecution,
				BiddingWindow:          Duration(protocol.DefaultBiddingWindow),
				RebidWindow:            Duration(protocol.DefaultRebidWindow),
				ClaimWindow:            Duration(protocol.DefaultClaimWindow),
				ClaimTimeout:           Duration(protocol.DefaultClaimTimeout),
				QueueTimeout:           Duration(protocol.DefaultQueueTimeout),
				ExecutionTimeout:       Duration(protocol.DefaultExecutionTimeout),
				LeaseGrace:             Duration(protocol.DefaultLeaseGrace),
				TombstoneTTL:           Duration(protocol.DefaultTombstoneTTL),
				BoardTick:              Duration(protocol.DefaultBoardTick),
				MaxAttempts:            protocol.DefaultMaxAttempts,
				MetricsRefreshInterval: Duration(protocol.DefaultMetricsRefreshInterval),
				LocalImageCacheTTL:     Duration(protocol.DefaultLocalImageCacheTTL),
			},
		},
	}
}

func splitBroker(addr string) (string, int) {
	addr = strings.TrimPrefix(strings.TrimPrefix(addr, "tcp://"), "mqtt://")
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return addr, 1883
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return host, 1883
	}
	return host, port
}

// Load parses YAML or JSON and fills every missing value: first from the code defaults,
// then from the global sections, and for each cluster from its own section.
func Load(data []byte) (Config, error) {
	js, err := yaml.YAMLToJSON(data)
	if err != nil {
		return Config{}, fmt.Errorf("parse: %w", err)
	}

	def := Defaults()
	fc := fileConfig{Mode: def.Mode, Broker: def.Broker, Dispatcher: def.Dispatcher, Agent: def.Agent}
	if err := decodeStrict(js, &fc); err != nil {
		return Config{}, err
	}

	cfg := Config{Mode: normalizeMode(fc.Mode), Broker: fc.Broker, Dispatcher: fc.Dispatcher, Agent: fc.Agent}
	cfg.Agent.Scoring.Objective = objective.NormalizeName(cfg.Agent.Scoring.Objective)
	for i, raw := range fc.Clusters {
		c := Cluster{
			Arch:        defaultArch,
			SSHUser:     defaultSSHUser,
			Mode:        cfg.Mode,
			LinkQuality: LinkQualitySpec(model.LinkWired.String()),
			Agent:       cfg.Agent,
		}
		if err := decodeStrict(raw, &c); err != nil {
			return Config{}, fmt.Errorf("clusters[%d]: %w", i, err)
		}
		c.Mode = normalizeMode(c.Mode)
		if lq, err := model.ParseLinkQuality(string(c.LinkQuality)); err == nil {
			c.LinkQuality = LinkQualitySpec(lq.String())
		}
		c.Agent.Scoring.Objective = objective.NormalizeName(c.Agent.Scoring.Objective)
		cfg.Clusters = append(cfg.Clusters, c)
	}
	return cfg, nil
}

func decodeStrict(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("decode: %w", err)
	}
	return nil
}

// normalizeMode also accepts "decentralized", the name used in the DRAB specification.
func normalizeMode(m string) string {
	m = strings.ToLower(strings.TrimSpace(m))
	if m == "decentralized" {
		return ModeDistributed
	}
	return m
}

// CommonMode returns the mode shared by all clusters, or "" if they differ.
func (c Config) CommonMode() string {
	mode := ""
	for i, cl := range c.Clusters {
		if i > 0 && cl.Mode != mode {
			return ""
		}
		mode = cl.Mode
	}
	return mode
}

func (c Config) NeedsDispatcher() bool {
	for _, cl := range c.Clusters {
		if cl.Mode == ModeCentralized {
			return true
		}
	}
	return false
}

// Validate returns errors that make the configuration unusable and warnings
// about values that work but are probably a mistake.
func (c Config) Validate() (errs, warns []string) {
	errf := func(format string, a ...any) { errs = append(errs, fmt.Sprintf(format, a...)) }
	warnf := func(format string, a ...any) { warns = append(warns, fmt.Sprintf(format, a...)) }

	if c.Broker.Host == "" {
		errf("broker.host is empty")
	}
	if c.Broker.Port < 1 || c.Broker.Port > 65535 {
		errf("broker.port %d is out of range", c.Broker.Port)
	}
	checkValue(errf, "broker.user", c.Broker.User)
	checkValue(errf, "broker.password", c.Broker.Password)

	if !validStrategies[c.Dispatcher.Strategy] {
		errf("dispatcher.strategy %q is invalid (fallback or reauction)", c.Dispatcher.Strategy)
	}
	if !validArchs[c.Dispatcher.Arch] {
		errf("dispatcher.arch %q is invalid (arm64, amd64 or arm)", c.Dispatcher.Arch)
	}
	checkAddr(errf, "dispatcher.http_addr", c.Dispatcher.HTTPAddr)
	checkPositive(errf, "dispatcher.bidding_window", c.Dispatcher.BiddingWindow)
	checkPositive(errf, "dispatcher.queue_timeout", c.Dispatcher.QueueTimeout)
	checkPositive(errf, "dispatcher.queue_retry_interval", c.Dispatcher.QueueRetryInterval)

	if len(c.Clusters) == 0 {
		errf("no clusters defined")
	}
	seen := map[string]bool{}
	modes := map[string]bool{}
	for i, cl := range c.Clusters {
		name := fmt.Sprintf("clusters[%d]", i)
		if cl.ID != "" {
			name = fmt.Sprintf("cluster %s", cl.ID)
		}
		if !clusterIDPattern.MatchString(cl.ID) {
			errf("%s: id %q is invalid (letters, digits, '.', '_' and '-' only; it is part of MQTT topics)", name, cl.ID)
		}
		if seen[cl.ID] {
			errf("%s: duplicate id", name)
		}
		seen[cl.ID] = true
		if _, ok := programs[cl.Mode]; !ok {
			errf("%s: mode %q is invalid (centralized or distributed)", name, cl.Mode)
		}
		modes[cl.Mode] = true
		if !validArchs[cl.Arch] {
			errf("%s: arch %q is invalid (arm64, amd64 or arm)", name, cl.Arch)
		}
		if _, err := model.ParseLinkQuality(string(cl.LinkQuality)); err != nil {
			errf("%s: link_quality: %v", name, err)
		}
		if cl.Host == "" {
			warnf("%s: host is empty, deploy.sh and bench.env skip this cluster", name)
		}
		checkValue(errf, name+": host", cl.Host)
		checkValue(errf, name+": ssh_user", cl.SSHUser)
		validateAgent(errf, warnf, name, cl)
	}

	if len(modes) > 1 {
		warnf("clusters use different modes; centralized and distributed agents do not talk to each other, bench.env is not generated")
	}
	if len(c.Clusters) > 0 && (c.Broker.Host == "localhost" || c.Broker.Host == "127.0.0.1") {
		warnf("broker.host is %s, agents on other machines will not reach the broker", c.Broker.Host)
	}
	return errs, warns
}

func validateAgent(errf, warnf func(string, ...any), name string, cl Cluster) {
	a := cl.Agent
	if a.Namespace == "" {
		errf("%s: agent.namespace is empty", name)
	}
	if a.Kubeconfig == "" {
		errf("%s: agent.kubeconfig is empty", name)
	}
	if !strings.HasPrefix(a.InstallDir, "/") {
		errf("%s: agent.install_dir %q must be an absolute path", name, a.InstallDir)
	}
	checkValue(errf, name+": agent.kubeconfig", a.Kubeconfig)
	checkValue(errf, name+": agent.install_dir", a.InstallDir)
	checkPositive(errf, name+": agent.metrics_timeout", a.MetricsTimeout)
	validateScoring(errf, warnf, name, a.Scoring)

	if cl.Mode != ModeDistributed {
		return
	}
	d := a.DRAB
	checkAddr(errf, name+": agent.drab.http_addr", d.HTTPAddr)
	durations := []struct {
		field string
		value Duration
	}{
		{"bidding_window", d.BiddingWindow},
		{"rebid_window", d.RebidWindow},
		{"claim_window", d.ClaimWindow},
		{"claim_timeout", d.ClaimTimeout},
		{"queue_timeout", d.QueueTimeout},
		{"execution_timeout", d.ExecutionTimeout},
		{"lease_grace", d.LeaseGrace},
		{"tombstone_ttl", d.TombstoneTTL},
		{"board_tick", d.BoardTick},
		{"metrics_refresh_interval", d.MetricsRefreshInterval},
		{"local_image_cache_ttl", d.LocalImageCacheTTL},
	}
	for _, v := range durations {
		checkPositive(errf, name+": agent.drab."+v.field, v.value)
	}
	if d.MaxAttempts < 1 {
		errf("%s: agent.drab.max_attempts must be at least 1", name)
	}
	if d.QueueTimeout > 0 && d.QueueTimeout <= d.BiddingWindow {
		warnf("%s: agent.drab.queue_timeout (%s) is not longer than bidding_window (%s), tasks expire before bids arrive", name, d.QueueTimeout, d.BiddingWindow)
	}
	if d.ClaimTimeout > 0 && d.ClaimTimeout <= d.ClaimWindow {
		warnf("%s: agent.drab.claim_timeout (%s) is not longer than claim_window (%s)", name, d.ClaimTimeout, d.ClaimWindow)
	}
	if d.BoardTick >= d.ClaimWindow {
		warnf("%s: agent.drab.board_tick (%s) is not shorter than claim_window (%s)", name, d.BoardTick, d.ClaimWindow)
	}
}

func validateScoring(errf, warnf func(string, ...any), name string, s Scoring) {
	if _, err := objective.Parse(s.Objective, objective.DefaultParams()); err != nil {
		errf("%s: agent.scoring.objective %q is invalid (%s or %s)", name, s.Objective, objective.NameReliability, objective.NameLegacy)
	}
	if s.Scale < 1 {
		errf("%s: agent.scoring.scale must be at least 1", name)
	}
	if s.SuccessWindowSize < 1 {
		errf("%s: agent.scoring.success_window_size must be at least 1", name)
	}
	for _, f := range []struct {
		k string
		v float64
	}{
		{"weight_cpu", s.WeightCPU}, {"weight_mem", s.WeightMem}, {"weight_image", s.WeightImage},
		{"weight_success_rate", s.WeightSuccessRate}, {"weight_link_quality", s.WeightLinkQuality},
		{"link_factor_wired", s.LinkFactorWired}, {"link_factor_wifi", s.LinkFactorWiFi}, {"link_factor_unstable", s.LinkFactorUnstable},
		{"laplace_alpha", s.LaplaceAlpha}, {"laplace_beta", s.LaplaceBeta},
	} {
		if f.v < 0 {
			errf("%s: agent.scoring.%s must not be negative", name, f.k)
		}
	}
	for _, f := range []struct {
		k string
		v float64
	}{
		{"weight_success_rate", s.WeightSuccessRate},
		{"link_factor_wired", s.LinkFactorWired}, {"link_factor_wifi", s.LinkFactorWiFi}, {"link_factor_unstable", s.LinkFactorUnstable},
	} {
		if f.v > 1 {
			errf("%s: agent.scoring.%s (%g) must be between 0 and 1", name, f.k, f.v)
		}
	}
	if s.WeightCPU+s.WeightMem+s.WeightImage+s.WeightLinkQuality == 0 {
		warnf("%s: agent.scoring base weights (weight_cpu, weight_mem, weight_image, weight_link_quality) are all 0", name)
	}
	if objective.NormalizeName(s.Objective) == objective.NameReliability && s.WeightSuccessRate == 0 {
		warnf("%s: agent.scoring.weight_success_rate is 0, reliability objective ignores success rate", name)
	}
	if s.HistoryFile != "" {
		if !strings.HasPrefix(s.HistoryFile, "/") {
			errf("%s: agent.scoring.history_file %q must be an absolute path", name, s.HistoryFile)
		}
		checkValue(errf, name+": agent.scoring.history_file", s.HistoryFile)
	}
}

func checkPositive(errf func(string, ...any), field string, d Duration) {
	if d <= 0 {
		errf("%s must be greater than 0", field)
	}
}

func checkAddr(errf func(string, ...any), field, addr string) {
	if _, _, err := net.SplitHostPort(addr); err != nil {
		errf("%s %q is not a valid listen address (e.g. \":8080\")", field, addr)
	}
}

// checkValue rejects characters that would break the generated env files.
func checkValue(errf func(string, ...any), field, v string) {
	if strings.ContainsAny(v, "'\\\n") {
		errf("%s must not contain quotes, backslashes or new lines", field)
	}
}
