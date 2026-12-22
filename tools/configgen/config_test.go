package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s-mqtt-agent/internal/model"
	"k8s-mqtt-agent/internal/objective"
	"k8s-mqtt-agent/pkg/protocol"
)

func envMap(env []envVar) map[string]string {
	m := map[string]string{}
	for _, e := range env {
		m[e.Key] = e.Value
	}
	return m
}

func mustLoad(t *testing.T, src string) Config {
	t.Helper()
	cfg, err := Load([]byte(src))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return cfg
}

func TestMinimalConfigGetsAllDefaults(t *testing.T) {
	cfg := mustLoad(t, `
broker: {host: 192.168.1.120}
clusters:
  - id: rpi-1
`)
	if errs, _ := cfg.Validate(); len(errs) > 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
	cl := cfg.Clusters[0]
	if cl.Mode != ModeDistributed || cl.Arch != "arm64" || cl.SSHUser != "pi" || cl.LinkQuality != "wired" {
		t.Errorf("mode/arch/ssh_user/link_quality = %s/%s/%s/%s, want distributed/arm64/pi/wired", cl.Mode, cl.Arch, cl.SSHUser, cl.LinkQuality)
	}
	if cfg.Broker.Port != 1883 || cfg.Broker.User != protocol.DefaultMQTTUser {
		t.Errorf("broker defaults not applied: %+v", cfg.Broker)
	}
	if cfg.Dispatcher.Strategy != protocol.DefaultStrategy {
		t.Errorf("strategy = %s, want %s", cfg.Dispatcher.Strategy, protocol.DefaultStrategy)
	}
	if time.Duration(cl.Agent.DRAB.ClaimWindow) != protocol.DefaultClaimWindow {
		t.Errorf("claim_window = %s, want %s", cl.Agent.DRAB.ClaimWindow, protocol.DefaultClaimWindow)
	}
	if !cl.Agent.DRAB.AllowLocalExecution {
		t.Error("allow_local_execution should default to true")
	}
	if cl.Agent.Scoring.Objective != objective.NameReliability || cl.Agent.Scoring.SuccessWindowSize != model.DefaultSuccessWindowSize {
		t.Errorf("scoring defaults not applied: %+v", cl.Agent.Scoring)
	}
	if cl.Agent.Scoring.LaplaceAlpha != model.DefaultLaplaceAlpha || cl.Agent.Scoring.LaplaceBeta != model.DefaultLaplaceBeta {
		t.Errorf("laplace defaults not applied: %+v", cl.Agent.Scoring)
	}
}

func TestClusterOverridesOnlyGivenFields(t *testing.T) {
	cfg := mustLoad(t, `
mode: distributed
broker: {host: 192.168.1.120}
agent:
  metrics_timeout: 5s
  drab: {bidding_window: 400ms}
clusters:
  - id: rpi-1
  - id: rpi-2
    agent:
      scoring: {objective: legacy, success_window_size: 50}
      drab: {allow_local_execution: false}
`)
	a1, a2 := cfg.Clusters[0].Agent, cfg.Clusters[1].Agent
	if time.Duration(a2.MetricsTimeout) != 5*time.Second || time.Duration(a2.DRAB.BiddingWindow) != 400*time.Millisecond {
		t.Errorf("global agent values not inherited by rpi-2: %+v", a2)
	}
	if a2.DRAB.AllowLocalExecution || !a1.DRAB.AllowLocalExecution {
		t.Errorf("override leaked: rpi-1=%v rpi-2=%v", a1.DRAB.AllowLocalExecution, a2.DRAB.AllowLocalExecution)
	}
	if a1.Scoring.Objective != objective.NameReliability || a2.Scoring.Objective != objective.NameLegacy || a2.Scoring.SuccessWindowSize != 50 {
		t.Errorf("scoring override mismatch: rpi-1=%+v rpi-2=%+v", a1.Scoring, a2.Scoring)
	}
}

func TestDecentralizedIsAliasOfDistributed(t *testing.T) {
	cfg := mustLoad(t, `
broker: {host: 10.0.0.1}
clusters: [{id: a, mode: Decentralized}]
`)
	if cfg.Clusters[0].Mode != ModeDistributed {
		t.Errorf("mode = %s", cfg.Clusters[0].Mode)
	}
}

func TestUnknownFieldIsRejected(t *testing.T) {
	_, err := Load([]byte(`
broker: {host: 10.0.0.1}
clusters:
  - id: rpi-1
    agent: {drab: {biding_window: 1s}}
`))
	if err == nil || !strings.Contains(err.Error(), "biding_window") {
		t.Fatalf("expected unknown field error, got %v", err)
	}
}

func TestJSONInputWorks(t *testing.T) {
	cfg := mustLoad(t, `{"broker": {"host": "10.0.0.1"}, "dispatcher": {"strategy": "reauction"}, "clusters": [{"id": "rpi-1"}]}`)
	if cfg.Dispatcher.Strategy != protocol.StrategyReauction {
		t.Errorf("strategy = %s", cfg.Dispatcher.Strategy)
	}
}

func TestValidationErrors(t *testing.T) {
	cfg := mustLoad(t, `
broker: {host: 10.0.0.1}
dispatcher: {strategy: roundrobin}
clusters:
  - {id: rpi-1, mode: distributed, link_quality: lte, agent: {scoring: {objective: bogus, success_window_size: 0, weight_success_rate: 1.5, link_factor_wifi: 1.2, history_file: relative/history.log}, drab: {max_attempts: 0, board_tick: 0s}}}
  - {id: rpi-1, arch: x86, link_quality: 3}
  - {id: "rpi/3"}
`)
	errs, _ := cfg.Validate()
	joined := strings.Join(errs, "\n")
	for _, want := range []string{"dispatcher.strategy", "link_quality", "agent.scoring.objective", "success_window_size", "weight_success_rate", "link_factor_wifi", "history_file", "max_attempts", "board_tick", "duplicate id", "arch \"x86\"", "id \"rpi/3\""} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing error about %q in:\n%s", want, joined)
		}
	}
}

func TestWarnings(t *testing.T) {
	cfg := mustLoad(t, `
clusters:
  - {id: rpi-1, mode: centralized}
  - {id: rpi-2, mode: distributed, agent: {drab: {queue_timeout: 100ms}}}
`)
	errs, warns := cfg.Validate()
	if len(errs) > 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
	joined := strings.Join(warns, "\n")
	for _, want := range []string{"different modes", "localhost", "queue_timeout", "host is empty"} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing warning about %q in:\n%s", want, joined)
		}
	}
}

func TestAgentEnv(t *testing.T) {
	cfg := mustLoad(t, `
broker: {host: 192.168.1.120}
agent:
  scoring: {link_factor_wired: 1.0, link_factor_wifi: 0.6, link_factor_unstable: 0.1}
clusters:
  - {id: rpi-1, mode: centralized, link_quality: 2}
  - {id: rpi-2, mode: distributed, link_quality: wifi}
`)
	central := envMap(AgentEnv(cfg, cfg.Clusters[0]))
	if central["MQTT_BROKER"] != "tcp://clusterless_admin:zaq1%40WSX@192.168.1.120:1883" {
		t.Errorf("MQTT_BROKER = %s", central["MQTT_BROKER"])
	}
	if central["OBJECTIVE_FUNCTION"] != "reliability" || central["SUCCESS_WINDOW_SIZE"] != "20" || central["SUCCESS_LAPLACE_ALPHA"] != "1" {
		t.Errorf("unexpected scoring env on centralized agent: %v", central)
	}
	if central["LINK_QUALITY"] != "unstable" || central["SCORE_LINK_FACTOR_WIFI"] != "0.6" || central["SCORE_LINK_FACTOR_UNSTABLE"] != "0.1" {
		t.Errorf("unexpected link quality env: %v", central)
	}
	if central["SUCCESS_HISTORY_FILE"] != "/home/pi/work/rpi-deploy/task_history.log" {
		t.Errorf("SUCCESS_HISTORY_FILE = %q", central["SUCCESS_HISTORY_FILE"])
	}
	if _, ok := central["BIDDING_WINDOW"]; ok {
		t.Error("centralized agent should not get DRAB variables")
	}
	drab := envMap(AgentEnv(cfg, cfg.Clusters[1]))
	if _, ok := central["AGENT_MODE"]; ok {
		t.Error("AGENT_MODE is not used anymore, the mode is chosen by the program")
	}
	if drab["CLUSTER_ID"] != "rpi-2" || drab["CLAIM_WINDOW"] != "100ms" || drab["EXECUTION_TIMEOUT"] != "2m0s" {
		t.Errorf("unexpected DRAB env: %v", drab)
	}
}

func TestDispatcherEnv(t *testing.T) {
	cfg := mustLoad(t, `
mode: centralized
broker: {host: 192.168.1.120}
dispatcher: {strategy: reauction, queue_timeout: 30s}
clusters: [{id: rpi-1}]
`)
	env := envMap(DispatcherEnv(cfg))
	want := map[string]string{
		"DISPATCHER_STRATEGY": "reauction",
		"MQTT_BROKER":         "tcp://192.168.1.120:1883",
		"MQTT_USER":           "clusterless_admin",
		"MQTT_PASS":           "zaq1@WSX",
		"BIDDING_WINDOW":      "1s",
		"QUEUE_TIMEOUT":       "30s",
	}
	for k, v := range want {
		if env[k] != v {
			t.Errorf("%s = %q, want %q", k, env[k], v)
		}
	}
}

func TestGenerateWritesMachineFolders(t *testing.T) {
	cfg := mustLoad(t, `
mode: centralized
broker: {host: 192.168.1.120}
clusters:
  - {id: rpi-1, host: 192.168.1.100}
  - {id: rpi-2, host: 192.168.1.110}
`)
	out := filepath.Join(t.TempDir(), "generated")
	files, err := Generate(cfg, "test.yaml", ".", out)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"bench.env", "build.sh", "deploy.sh", "dispatcher/dispatcher.env", "dispatcher/run.sh", "resolved.yaml",
		"rpi-1/agent.env", "rpi-1/k8s-mqtt-agent.service", "rpi-2/agent.env", "rpi-2/k8s-mqtt-agent.service"}
	if strings.Join(files, ",") != strings.Join(want, ",") {
		t.Errorf("files = %v\nwant    %v", files, want)
	}

	unit, _ := os.ReadFile(filepath.Join(out, "rpi-1", "k8s-mqtt-agent.service"))
	if !strings.Contains(string(unit), "EnvironmentFile=/home/pi/work/rpi-deploy/agent.env") {
		t.Errorf("unit does not load the env file:\n%s", unit)
	}

	// The resolved file must load back to the same config.
	resolved, _ := os.ReadFile(filepath.Join(out, "resolved.yaml"))
	again, err := Load(resolved)
	if err != nil {
		t.Fatalf("resolved.yaml does not load: %v", err)
	}
	if again.Clusters[1].Agent.DRAB.TombstoneTTL != cfg.Clusters[1].Agent.DRAB.TombstoneTTL {
		t.Error("resolved.yaml lost values")
	}

	if _, err := Generate(cfg, "test.yaml", ".", out); err != nil {
		t.Errorf("regenerating into own folder failed: %v", err)
	}
}

func TestDistributedSkipsDispatcher(t *testing.T) {
	cfg := mustLoad(t, `
mode: distributed
broker: {host: 192.168.1.120}
clusters: [{id: rpi-1}]
`)
	files, err := Generate(cfg, "test.yaml", ".", filepath.Join(t.TempDir(), "out"))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if strings.HasPrefix(f, "dispatcher") {
			t.Errorf("dispatcher file generated in distributed mode: %s", f)
		}
	}
}

func TestGenerateRefusesForeignFolder(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "keep.txt"), []byte("x"), 0o644)
	cfg := mustLoad(t, `{"broker": {"host": "10.0.0.1"}, "clusters": [{"id": "rpi-1"}]}`)
	if _, err := Generate(cfg, "test.yaml", ".", dir); err == nil {
		t.Fatal("expected refusal to overwrite a folder not created by configgen")
	}
	if _, err := os.Stat(filepath.Join(dir, "keep.txt")); err != nil {
		t.Fatal("foreign file was removed")
	}
}

func TestBenchEnv(t *testing.T) {
	distributed := mustLoad(t, `
broker: {host: 192.168.1.120}
agent: {drab: {http_addr: ":9090"}}
clusters:
  - {id: rpi-1, host: 192.168.1.100}
  - {id: rpi-2, host: 192.168.1.110, ssh_user: admin}
`)
	env := envMap(BenchEnv(distributed))
	want := map[string]string{
		"MODE":       "distributed",
		"WORKERS":    "pi@192.168.1.100 admin@192.168.1.110",
		"DISPATCHER": "http://192.168.1.100:9090,http://192.168.1.110:9090",
		"BROKER":     "tcp://clusterless_admin:zaq1%40WSX@192.168.1.120:1883",
	}
	for k, v := range want {
		if env[k] != v {
			t.Errorf("%s = %q, want %q", k, env[k], v)
		}
	}

	centralized := mustLoad(t, `
mode: centralized
broker: {host: 192.168.1.120}
clusters: [{id: rpi-1, host: 192.168.1.100}]
`)
	if got := envMap(BenchEnv(centralized))["DISPATCHER"]; got != "http://127.0.0.1:8080" {
		t.Errorf("centralized DISPATCHER = %q", got)
	}
}

func TestDeployScriptListsClustersWithHost(t *testing.T) {
	cfg := mustLoad(t, `
broker: {host: 192.168.1.120}
clusters:
  - {id: rpi-1, host: 192.168.1.100}
  - {id: rpi-2}
`)
	script := deployScript(cfg)
	if !strings.Contains(script, "deploy 'rpi-1' 'pi@192.168.1.100' '/home/pi/work/rpi-deploy'") {
		t.Errorf("rpi-1 is not deployed:\n%s", script)
	}
	if !strings.Contains(script, "rpi-2 skipped") {
		t.Error("cluster without host should be skipped")
	}
	if strings.Contains(script, "dispatcher/run.sh") {
		t.Error("distributed mode does not need the dispatcher")
	}
}
