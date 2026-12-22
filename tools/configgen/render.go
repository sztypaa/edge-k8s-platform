package main

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"sigs.k8s.io/yaml"

	"k8s-mqtt-agent/internal/config"
)

type envVar struct {
	Key, Value string
}

func brokerURL(b Broker, withCredentials bool) string {
	u := url.URL{Scheme: "tcp", Host: net.JoinHostPort(b.Host, strconv.Itoa(b.Port))}
	if withCredentials && b.User != "" {
		u.User = url.UserPassword(b.User, b.Password)
	}
	return u.String()
}

// AgentEnv returns the environment variables read by internal/config and distributed_agent/config.go.
func AgentEnv(c Config, cl Cluster) []envVar {
	a := cl.Agent
	s := a.Scoring
	historyFile := s.HistoryFile
	if historyFile == "" {
		historyFile = path.Join(a.InstallDir, config.HistoryFileName)
	}
	env := []envVar{
		{"CLUSTER_ID", cl.ID},
		{"K8S_NAMESPACE", a.Namespace},
		{"MQTT_BROKER", brokerURL(c.Broker, true)},
		{"KUBECONFIG", a.Kubeconfig},
		{"METRICS_TIMEOUT", a.MetricsTimeout.String()},
		{"LINK_QUALITY", string(cl.LinkQuality)},
		{"OBJECTIVE_FUNCTION", s.Objective},
		{"SCORE_SCALE", strconv.FormatInt(s.Scale, 10)},
		{"SCORE_WEIGHT_CPU", formatFloat(s.WeightCPU)},
		{"SCORE_WEIGHT_MEM", formatFloat(s.WeightMem)},
		{"SCORE_WEIGHT_IMAGE", formatFloat(s.WeightImage)},
		{"SCORE_WEIGHT_SUCCESS_RATE", formatFloat(s.WeightSuccessRate)},
		{"SCORE_WEIGHT_LINK_QUALITY", formatFloat(s.WeightLinkQuality)},
		{"SCORE_LINK_FACTOR_WIRED", formatFloat(s.LinkFactorWired)},
		{"SCORE_LINK_FACTOR_WIFI", formatFloat(s.LinkFactorWiFi)},
		{"SCORE_LINK_FACTOR_UNSTABLE", formatFloat(s.LinkFactorUnstable)},
		{"SUCCESS_WINDOW_SIZE", strconv.Itoa(s.SuccessWindowSize)},
		{"SUCCESS_LAPLACE_ALPHA", formatFloat(s.LaplaceAlpha)},
		{"SUCCESS_LAPLACE_BETA", formatFloat(s.LaplaceBeta)},
		{"SUCCESS_HISTORY_FILE", historyFile},
	}
	if cl.Mode != ModeDistributed {
		return env
	}
	d := a.DRAB
	return append(env,
		envVar{"HTTP_ADDR", d.HTTPAddr},
		envVar{"ALLOW_LOCAL_EXECUTION", strconv.FormatBool(d.AllowLocalExecution)},
		envVar{"BIDDING_WINDOW", d.BiddingWindow.String()},
		envVar{"REBID_WINDOW", d.RebidWindow.String()},
		envVar{"CLAIM_WINDOW", d.ClaimWindow.String()},
		envVar{"CLAIM_TIMEOUT", d.ClaimTimeout.String()},
		envVar{"QUEUE_TIMEOUT", d.QueueTimeout.String()},
		envVar{"EXECUTION_TIMEOUT", d.ExecutionTimeout.String()},
		envVar{"LEASE_GRACE", d.LeaseGrace.String()},
		envVar{"TOMBSTONE_TTL", d.TombstoneTTL.String()},
		envVar{"BOARD_TICK", d.BoardTick.String()},
		envVar{"MAX_ATTEMPTS", strconv.Itoa(d.MaxAttempts)},
		envVar{"METRICS_REFRESH_INTERVAL", d.MetricsRefreshInterval.String()},
		envVar{"LOCAL_IMAGE_CACHE_TTL", d.LocalImageCacheTTL.String()},
	)
}

// DispatcherEnv returns the environment variables read by dispatcher/dispatcher.go.
func DispatcherEnv(c Config) []envVar {
	d := c.Dispatcher
	return []envVar{
		{"DISPATCHER_STRATEGY", d.Strategy},
		{"MQTT_BROKER", brokerURL(c.Broker, false)},
		{"MQTT_USER", c.Broker.User},
		{"MQTT_PASS", c.Broker.Password},
		{"HTTP_ADDR", d.HTTPAddr},
		{"BIDDING_WINDOW", d.BiddingWindow.String()},
		{"QUEUE_TIMEOUT", d.QueueTimeout.String()},
		{"QUEUE_RETRY_INTERVAL", d.QueueRetryInterval.String()},
	}
}

// BenchEnv returns the settings for bench/common.sh, so the benchmarks use the same machines.
func BenchEnv(c Config) []envVar {
	var workers, agents []string
	for _, cl := range c.Clusters {
		if cl.Host == "" {
			continue
		}
		workers = append(workers, cl.SSHUser+"@"+cl.Host)
		_, port, _ := net.SplitHostPort(cl.Agent.DRAB.HTTPAddr)
		agents = append(agents, "http://"+net.JoinHostPort(cl.Host, port))
	}
	env := []envVar{
		{"MODE", c.CommonMode()},
		{"WORKERS", strings.Join(workers, " ")},
		{"BROKER", brokerURL(c.Broker, true)},
	}
	if c.CommonMode() == ModeDistributed {
		return append(env, envVar{"DISPATCHER", strings.Join(agents, ",")})
	}
	_, port, _ := net.SplitHostPort(c.Dispatcher.HTTPAddr)
	return append(env, envVar{"DISPATCHER", "http://" + net.JoinHostPort("127.0.0.1", port)})
}

func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

func envFile(header string, env []envVar) string {
	var b strings.Builder
	b.WriteString(header)
	for _, e := range env {
		fmt.Fprintf(&b, "%s='%s'\n", e.Key, e.Value)
	}
	return b.String()
}

func serviceUnit(cl Cluster) string {
	dir := cl.Agent.InstallDir
	return fmt.Sprintf(`[Unit]
Description=K8s Control Plane MQTT Agent (%s, %s)
After=network-online.target k3s.service
Wants=network-online.target

[Service]
EnvironmentFile=%s/agent.env
ExecStart=%s/agent
Restart=on-failure
RestartSec=5
User=root

[Install]
WantedBy=multi-user.target
`, cl.ID, cl.Mode, dir, dir)
}

const dispatcherRunScript = `#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

if pgrep -x dispatcher-bin > /dev/null; then
  echo "dispatcher is already running, stop it first: pkill -x dispatcher-bin" >&2
  exit 1
fi

set -a
. ./dispatcher.env
set +a

nohup ./dispatcher-bin > dispatcher.log 2>&1 < /dev/null &
disown
echo "dispatcher started, log: $(pwd)/dispatcher.log"
`

// deployScript copies every agent to its Raspberry Pi and restarts the service.
// It uses SSH_PASS for ssh and sudo, the same way as bench/common.sh.
func deployScript(c Config) string {
	var b strings.Builder
	b.WriteString(`#!/usr/bin/env bash
# Generated by tools/configgen. Copies the agents to the Raspberry Pi and restarts them.
#   SSH_PASS=<password of the user on the Raspberry Pi> bash deploy/generated/deploy.sh
set -euo pipefail
OUT="$(cd "$(dirname "$0")" && pwd)"

if [[ -z "${SSH_PASS:-}" ]]; then
  echo "Set SSH_PASS (password of the user on the Raspberry Pi, used for ssh and sudo)" >&2
  exit 1
fi
ASKPASS="$(mktemp)"
chmod 700 "${ASKPASS}"
trap 'rm -f "${ASKPASS}"' EXIT
printf '#!/usr/bin/env bash\nprintf "%%s\\n" "${SSH_PASS}"\n' > "${ASKPASS}"
export SSH_PASS SSH_ASKPASS="${ASKPASS}" SSH_ASKPASS_REQUIRE=force DISPLAY="${DISPLAY:-dummy:0}"
SSH_OPTS=(-o StrictHostKeyChecking=accept-new)

# remote <user@host> <install dir> <script>: runs the script with $PW set to SSH_PASS and $1 set to the dir
remote() {
  { printf '%s\n' "${SSH_PASS}"; printf '%s\n' "$3"; } | ssh "${SSH_OPTS[@]}" "$1" "IFS= read -r PW; export PW; bash -s -- '$2'"
}

STOP='set -e
s() { printf "%s\n" "$PW" | sudo -S -p "" "$@"; }
s systemctl stop k8s-mqtt-agent 2>/dev/null || true
s rm -rf /etc/systemd/system/k8s-mqtt-agent.service.d
rm -rf /tmp/k8s-mqtt-agent-deploy
mkdir -p /tmp/k8s-mqtt-agent-deploy'

# The files are copied to /tmp first and moved with sudo, because the agent binary
# in the install dir usually belongs to root.
START='set -e
s() { printf "%s\n" "$PW" | sudo -S -p "" "$@"; }
src=/tmp/k8s-mqtt-agent-deploy
s mkdir -p "$1"
s install -m 755 "$src/agent" "$1/agent"
s install -m 600 "$src/agent.env" "$1/agent.env"
s install -m 644 "$src/k8s-mqtt-agent.service" /etc/systemd/system/k8s-mqtt-agent.service
rm -rf "$src"
s systemctl daemon-reload
s systemctl enable --now k8s-mqtt-agent >/dev/null 2>&1
sleep 2
echo "    k8s-mqtt-agent: $(systemctl is-active k8s-mqtt-agent)"'

deploy() {
  local id="$1" target="$2" dir="$3"
  if [[ ! -x "${OUT}/${id}/agent" ]]; then
    echo "${OUT}/${id}/agent is missing, run build.sh first" >&2
    exit 1
  fi
  echo "==> ${id} (${target})"
  remote "${target}" "${dir}" "${STOP}"
  scp -q "${SSH_OPTS[@]}" "${OUT}/${id}/agent" "${OUT}/${id}/agent.env" "${OUT}/${id}/k8s-mqtt-agent.service" "${target}:/tmp/k8s-mqtt-agent-deploy/"
  remote "${target}" "${dir}" "${START}"
}

`)
	for _, cl := range c.Clusters {
		if cl.Host == "" {
			fmt.Fprintf(&b, "echo \"==> %s skipped, no host in the config\"\n", cl.ID)
			continue
		}
		fmt.Fprintf(&b, "deploy '%s' '%s@%s' '%s'\n", cl.ID, cl.SSHUser, cl.Host, cl.Agent.InstallDir)
	}
	if c.NeedsDispatcher() {
		b.WriteString("\necho \"Agents are running. Start the dispatcher on the VM: bash ${OUT}/dispatcher/run.sh\"\n")
	}
	return b.String()
}

func buildScript(c Config, repoRel string) string {
	var b strings.Builder
	b.WriteString("#!/usr/bin/env bash\n")
	b.WriteString("# Generated by tools/configgen. Builds binaries and copies them into the machine folders.\n")
	b.WriteString("set -euo pipefail\n")
	b.WriteString("OUT=\"$(cd \"$(dirname \"$0\")\" && pwd)\"\n")
	fmt.Fprintf(&b, "REPO=\"$(cd \"$OUT/%s\" && pwd)\"\n", repoRel)
	b.WriteString("mkdir -p \"$OUT/bin\"\n\n")

	type build struct{ program, arch string }
	seen := map[build]bool{}
	var builds []build
	for _, cl := range c.Clusters {
		key := build{programs[cl.Mode], cl.Arch}
		if !seen[key] {
			seen[key] = true
			builds = append(builds, key)
		}
	}
	sort.Slice(builds, func(i, j int) bool {
		return builds[i].program+builds[i].arch < builds[j].program+builds[j].arch
	})
	for _, bl := range builds {
		fmt.Fprintf(&b, "(cd \"$REPO\" && GOOS=linux GOARCH=%s go build -o \"$OUT/bin/%s-linux-%s\" ./%s)\n", bl.arch, bl.program, bl.arch, bl.program)
	}
	for _, cl := range c.Clusters {
		fmt.Fprintf(&b, "cp \"$OUT/bin/%s-linux-%s\" \"$OUT/%s/agent\"\n", programs[cl.Mode], cl.Arch, cl.ID)
	}

	if c.NeedsDispatcher() {
		a := c.Dispatcher.Arch
		fmt.Fprintf(&b, "\n(cd \"$REPO/dispatcher\" && GOOS=linux GOARCH=%s go build -o \"$OUT/bin/dispatcher-linux-%s\" .)\n", a, a)
		fmt.Fprintf(&b, "cp \"$OUT/bin/dispatcher-linux-%s\" \"$OUT/dispatcher/dispatcher-bin\"\n", a)
	}
	b.WriteString("\necho \"Built into $OUT\"\n")
	return b.String()
}

// Generate writes one folder per machine plus resolved.yaml and the scripts into outDir.
func Generate(c Config, source, repoRoot, outDir string) ([]string, error) {
	header := fmt.Sprintf("# Generated by tools/configgen from %s. Do not edit, change the config and run the generator again.\n", source)
	files := map[string]string{}

	resolved, err := yaml.Marshal(c)
	if err != nil {
		return nil, err
	}
	files["resolved.yaml"] = header + string(resolved)

	for _, cl := range c.Clusters {
		files[filepath.Join(cl.ID, "agent.env")] = envFile(header, AgentEnv(c, cl))
		files[filepath.Join(cl.ID, "k8s-mqtt-agent.service")] = header + serviceUnit(cl)
	}
	if c.NeedsDispatcher() {
		files[filepath.Join("dispatcher", "dispatcher.env")] = envFile(header, DispatcherEnv(c))
		files[filepath.Join("dispatcher", "run.sh")] = dispatcherRunScript
	}
	if c.CommonMode() != "" {
		files["bench.env"] = envFile(header, BenchEnv(c))
	}
	files["deploy.sh"] = deployScript(c)

	absOut, err := filepath.Abs(outDir)
	if err != nil {
		return nil, err
	}
	absRepo, err := filepath.Abs(repoRoot)
	if err != nil {
		return nil, err
	}
	repoRel, err := filepath.Rel(absOut, absRepo)
	if err != nil {
		return nil, err
	}
	files["build.sh"] = buildScript(c, filepath.ToSlash(repoRel))

	if err := clearOutDir(absOut); err != nil {
		return nil, err
	}
	var written []string
	for name, content := range files {
		path := filepath.Join(absOut, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, err
		}
		mode := os.FileMode(0o644)
		switch filepath.Ext(name) {
		case ".sh":
			mode = 0o755
		case ".env":
			mode = 0o600
		}
		if err := os.WriteFile(path, []byte(content), mode); err != nil {
			return nil, err
		}
		written = append(written, filepath.ToSlash(name))
	}
	sort.Strings(written)
	return written, nil
}

// clearOutDir removes the previous output, but only if the folder was created by this tool.
func clearOutDir(dir string) error {
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) || (err == nil && len(entries) == 0) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(dir, "resolved.yaml")); err != nil {
		return fmt.Errorf("%s is not empty and was not generated by configgen, choose another -out", dir)
	}
	return os.RemoveAll(dir)
}
