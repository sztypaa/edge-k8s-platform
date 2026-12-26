#!/usr/bin/env bash
# All tests on the lab VMs (2 vCPU per cluster), with parameters that fit them. Run on edge-control
# after deploying the agents. MODE and the list of clusters come from deploy/generated/bench.env.
# The tests use the first two clusters, only B4 is repeated for more of them (SCALE).
#   REGISTRY=<login>/edge-task ./bench/run_lab.sh          # all tests of the mode
#   REGISTRY=<login>/edge-task ./bench/run_lab.sh 3 4      # only B3 and B4
set -uo pipefail
cd "$(dirname "$0")/.."

: "${REGISTRY:?Set REGISTRY, e.g. REGISTRY=login/edge-task}"
set -a
. deploy/generated/bench.env
set +a
export REGISTRY SSH_PASS="${SSH_PASS:-keyauth}" TASK_CMD="${TASK_CMD:-sleep 2}"
read -r -a ALL <<< "${WORKERS}"
SCALE="${SCALE:-4 8 12}"

# use_clusters <n>: starts the agents of the first n clusters and stops the other ones
use_clusters() {
  local i action
  for i in "${!ALL[@]}"; do
    action=start
    ((i < $1)) || action=stop
    ssh -n "${ALL[$i]}" "sudo systemctl ${action} k8s-mqtt-agent" || echo "[WARN] ${ALL[$i]}: ${action} failed"
  done
  export WORKERS="${ALL[*]:0:$1}"
  if [[ "${MODE}" == distributed ]]; then
    unset DISPATCHER
  fi
  sleep 5
}
trap 'use_clusters "${#ALL[@]}"' EXIT

run() {
  echo "######## $(date '+%F %T') ${MODE}: $*"
  env "$@" || echo "######## FAILED: $*"
}

b1() { run REPEAT=3 bash bench/run_b1.sh; }
b2() { run CPU=750 WEIGHTS="0 0.4" REPEAT=6 bash bench/run_b2.sh; }
b3() { run CPU=500 bash bench/run_b3.sh; }
b4() {
  local n
  run BURST_CPU=500 bash bench/run_b4.sh
  for n in ${SCALE}; do
    ((n <= ${#ALL[@]})) || continue
    use_clusters "${n}"
    run BURST_CPU=500 WINDOWS=250ms TASKS=10 REPEAT=2 bash bench/run_b4.sh
  done
  use_clusters 2
}
b5() {
  if [[ "${MODE}" == distributed ]]; then
    run BURST_CPU=500 TUNED_SCENARIOS="edg100 edg200" SEQ_TASKS=5 bash bench/run_b5.sh
  else
    run BURST_CPU=500 SCENARIOS="lcl edg20 edg100 edg200" SEQ_TASKS=5 REPEAT=5 bash bench/run_b5.sh
  fi
}
b6() {
  local phases="none cut stop"
  [[ "${MODE}" == centralized ]] && phases="${phases} dispatcher"
  run CPU=375 PHASES="${phases}" REPEAT=2 bash bench/run_b6.sh
}
b7() { run CPU=375 REPEAT=3 bash bench/run_b7.sh; }

if (($# == 0)); then
  if [[ "${MODE}" == distributed ]]; then
    set -- 1 2 3 4 5 6 7
  else
    set -- 3 4 5 6
  fi
fi

if [[ "${MODE}" == distributed ]]; then
  pkill -x dispatcher-bin
fi
use_clusters 2
for t in "$@"; do
  "b${t}"
done
echo "######## $(date '+%F %T') done"
