#!/usr/bin/env bash
# Shared settings for run_b1.sh ... run_b7.sh. Run them on the VM.
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(dirname "${BENCH_DIR}")"
export PATH="/usr/local/go/bin:${HOME}/go/bin:/snap/bin:${PATH}"

REGISTRY="${REGISTRY:-sztypaa/rpi-task}"
read -r -a WORKERS <<< "${WORKERS:-pi@192.168.1.100 pi@192.168.1.110}"
CLUSTERS="${#WORKERS[@]}"

# MODE=centralized: tasks go to the dispatcher on the VM (Stage I).
# MODE=distributed: tasks go to the distributed agents on the Raspberry Pi in turn (Stage II, DRAB).
MODE="${MODE:-centralized}"
case "${MODE}" in
  centralized)
    DISPATCHER="${DISPATCHER:-http://127.0.0.1:8080}"
    RESULTS_DIR="${RESULTS_DIR:-${HOME}/bench-results}"
    ;;
  distributed)
    if [[ -z "${DISPATCHER:-}" ]]; then
      agents=()
      for worker in "${WORKERS[@]}"; do
        agents+=("http://${worker#*@}:${AGENT_PORT:-8080}")
      done
      DISPATCHER="$(IFS=,; echo "${agents[*]}")"
    fi
    # Stage II results are kept apart from Stage I
    RESULTS_DIR="${RESULTS_DIR:-${HOME}/bench-results/distributed}"
    ;;
  *)
    echo "MODE must be centralized or distributed, got '${MODE}'" >&2
    exit 1
    ;;
esac
LOADGEN=/tmp/loadgen-bin
DISPATCHER_BIN=/tmp/dispatcher-bin

if [[ -z "${TASK_CMD:-}" ]]; then
  echo "Set TASK_CMD to the command run in the task container, e.g. TASK_CMD=\"/task --sleep 2s\"" >&2
  exit 1
fi

mkdir -p "${RESULTS_DIR}"
(cd "${REPO_DIR}" && go build -o "${LOADGEN}" ./bench/loadgen)

loadgen() {
  "${LOADGEN}" -dispatcher "${DISPATCHER}" -clusters "${CLUSTERS}" ${BROKER:+-broker "${BROKER}"} "$@"
}

# Commands added with on_exit run when the script ends, also after an error or Ctrl+C.
ON_EXIT=()
on_exit() {
  ON_EXIT=("$1" "${ON_EXIT[@]}")
}
run_on_exit() {
  local cmd
  for cmd in "${ON_EXIT[@]}"; do
    eval "${cmd}" || true
  done
}
trap run_on_exit EXIT

# Non-interactive ssh to the Raspberry Pi (same password for ssh and sudo, as in deploy_and_test.sh)
setup_ssh() {
  if [[ -z "${SSH_PASS:-}" ]]; then
    echo "Set SSH_PASS (password of user pi), it is needed for ssh and sudo on the Raspberry Pi" >&2
    exit 1
  fi
  ASKPASS_SCRIPT="$(mktemp)"
  chmod 700 "${ASKPASS_SCRIPT}"
  on_exit 'rm -f "${ASKPASS_SCRIPT}"'
  printf '#!/usr/bin/env bash\nprintf "%%s\\n" "${SSH_PASS}"\n' > "${ASKPASS_SCRIPT}"
  export SSH_PASS SSH_ASKPASS="${ASKPASS_SCRIPT}" SSH_ASKPASS_REQUIRE=force DISPLAY="${DISPLAY:-dummy:0}"
}

# run_as_root <worker> <command>
run_as_root() {
  printf '%s\n' "${SSH_PASS}" | ssh -o StrictHostKeyChecking=accept-new "$1" "sudo -S -p '' sh -c '$2'"
}

# kubelet reports the list of images on the node with a delay of up to about a minute
wait_for_kubelet() {
  sleep 60
}

# Removes the given images from every Raspberry Pi, so the next task has to pull them (cold start).
remove_images() {
  for worker in "${WORKERS[@]}"; do
    printf '%s\n' "${SSH_PASS}" | ssh -o StrictHostKeyChecking=accept-new "${worker}" "
      IFS= read -r PW
      for img in $*; do
        if printf '%s\n' \"\${PW}\" | sudo -S -p '' k3s crictl inspecti \"docker.io/\${img}\" >/dev/null 2>&1; then
          printf '%s\n' \"\${PW}\" | sudo -S -p '' k3s crictl rmi \"docker.io/\${img}\" >/dev/null || echo \"  [WARN] \${img} not removed on \$(hostname)\"
        fi
      done
    "
  done
}

# Pulls the given images on one Raspberry Pi: pull_images_on <worker> <image>...
pull_images_on() {
  local worker="$1"
  shift
  printf '%s\n' "${SSH_PASS}" | ssh -o StrictHostKeyChecking=accept-new "${worker}" "
    IFS= read -r PW
    for img in $*; do
      printf '%s\n' \"\${PW}\" | sudo -S -p '' k3s crictl pull \"docker.io/\${img}\" >/dev/null
    done
  "
}

# Pulls the given images on every Raspberry Pi, so the next task starts warm on any cluster.
pull_images() {
  for worker in "${WORKERS[@]}"; do
    pull_images_on "${worker}" "$@"
  done
}

AGENT_SERVICE=k8s-mqtt-agent
BENCH_ENV=/etc/k8s-mqtt-agent-bench.env
BENCH_DROPIN="/etc/systemd/system/${AGENT_SERVICE}.service.d"

# set_agent <worker> NAME=value...: restarts the agent with these variables on top of its own
# configuration. reset_agents restores the original one, it also runs when the script ends.
set_agent() {
  local worker="$1" vars
  shift
  vars="$(printf '%s\\n' "$@")"
  run_as_root "${worker}" "mkdir -p ${BENCH_DROPIN} && printf \"${vars}\" > ${BENCH_ENV} &&
    printf \"[Service]\\nEnvironmentFile=${BENCH_ENV}\\n\" > ${BENCH_DROPIN}/bench.conf &&
    systemctl daemon-reload && systemctl restart ${AGENT_SERVICE}"
}

set_agents() {
  for worker in "${WORKERS[@]}"; do
    set_agent "${worker}" "$@"
  done
  sleep 5
}

reset_agents() {
  for worker in "${WORKERS[@]}"; do
    run_as_root "${worker}" "rm -f ${BENCH_DROPIN}/bench.conf ${BENCH_ENV}; systemctl daemon-reload; systemctl restart ${AGENT_SERVICE}"
  done
}

build_dispatcher() {
  (cd "${REPO_DIR}/dispatcher" && go build -o "${DISPATCHER_BIN}" .)
}

stop_dispatcher() {
  pkill -x dispatcher-bin || true
  sleep 1
}

# start_dispatcher <flags>, e.g. start_dispatcher -strategy=fallback -bidding-window=250ms
start_dispatcher() {
  stop_dispatcher
  nohup "${DISPATCHER_BIN}" ${BROKER:+-broker "${BROKER}"} "$@" >> /tmp/dispatcher.log 2>&1 < /dev/null &
  sleep 2
  if ! kill -0 $! 2>/dev/null; then
    echo "Error: dispatcher failed to start. Logs:" >&2
    tail /tmp/dispatcher.log >&2
    exit 1
  fi
}

broker_host="${BROKER:-tcp://192.168.1.120:1883}"
broker_host="${broker_host#*://}"
broker_host="${broker_host##*@}"
BROKER_IP="${BROKER_IP:-${broker_host%%:*}}"
if [[ "${BROKER_IP}" == localhost || "${BROKER_IP}" == 127.* ]]; then
  BROKER_IP=192.168.1.120
fi

# netem_iface <worker>: interface used to reach the broker (NETEM_IFACE overrides it)
netem_iface() {
  local dev="${NETEM_IFACE:-}"
  if [[ -z "${dev}" ]]; then
    dev="$(ssh -o StrictHostKeyChecking=accept-new "$1" "ip -o route get ${BROKER_IP}" | sed -n 's/.* dev \([^ ]*\).*/\1/p')"
  fi
  if [[ -z "${dev}" ]]; then
    echo "No route from $1 to ${BROKER_IP}, set NETEM_IFACE" >&2
    return 1
  fi
  echo "${dev}"
}

# netem_on <worker> <rtt ms>: link conditions that add <rtt ms> to the round trip between two workers,
# with the proportions from Table III in Michalke et al. 2025: every worker adds delay = rtt/2,
# jitter = rtt/10 and loss = 0.008% per ms of rtt.
netem_on() {
  local dev params
  dev="$(netem_iface "$1")"
  params="$(awk -v rtt="$2" 'BEGIN { printf "delay %gms %gms loss %g%%", rtt / 2, rtt / 10, rtt * 0.008 }')"
  if [[ "$2" == 0 ]]; then
    netem_off "$1"
  elif ! run_as_root "$1" "tc qdisc replace dev ${dev} root netem ${params}"; then
    echo "tc netem failed on $1 (is the sch_netem kernel module available?)" >&2
    return 1
  else
    echo "  $1 ${dev}: ${params}"
  fi
}

netem_off() {
  run_as_root "$1" "tc qdisc del dev $(netem_iface "$1") root 2>/dev/null || true"
}

netem_all() {
  for worker in "${WORKERS[@]}"; do
    netem_on "${worker}" "$1"
  done
}

netem_all_off() {
  for worker in "${WORKERS[@]}"; do
    netem_off "${worker}"
  done
}
