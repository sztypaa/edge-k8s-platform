#!/usr/bin/env bash
# B5: impact of network conditions between the clusters, scenarios taken from
# Michalke et al. 2025 (Evaluating the Impact of Inter-Cluster Communications in Edge Computing).
# The number in the scenario is the round trip time in ms added between two clusters. The scenarios
# above edg20 are not in the paper, they are calculated the same way to reach the timing windows of DRAB.
# For every scenario a sequential series measures the assignment time, and a burst checks double
# executions and tasks left without an executor until their lease expires.
# With MODE=distributed the scenarios from TUNED_SCENARIOS are repeated with a longer CLAIM_TIMEOUT.
#   SSH_PASS=... TASK_CMD="..." ./bench/run_b5.sh
source "$(dirname "$0")/common.sh"
setup_ssh

SCENARIOS="${SCENARIOS:-lcl edg2.5 edg5 edg10 edg15 edg20 edg50 edg100 edg200}"
TUNED_SCENARIOS="${TUNED_SCENARIOS-edg50 edg100 edg200}"
TUNED_CLAIM_TIMEOUT="${TUNED_CLAIM_TIMEOUT:-1s}"
SEQ_TASKS="${SEQ_TASKS:-10}"
BURST_TASKS="${BURST_TASKS:-10}"
BURST_CPU="${BURST_CPU:-1000}"
REPEAT="${REPEAT:-10}"
IMAGE="${REGISTRY}:light"
OUT="${RESULTS_DIR}/b5.csv"
LOG="${RESULTS_DIR}/b5_$(date +%Y%m%d_%H%M%S).log"

on_exit netem_all_off

echo "==> B5 warm-up: ${IMAGE} on every Raspberry Pi"
pull_images "${IMAGE}"
wait_for_kubelet

if [[ "${MODE}" == centralized ]]; then
  build_dispatcher
  start_dispatcher -bidding-window="${BIDDING_WINDOW:-250ms}"
  on_exit start_dispatcher
fi

# run_scenario <scenario> <label prefix>
run_scenario() {
  local rtt="${1#edg}" label="$2-${1//./-}"
  [[ "$1" == lcl ]] && rtt=0
  echo "==> B5 $1: RTT +${rtt} ms"
  netem_all "${rtt}"

  for i in $(seq 1 "${REPEAT}"); do
    echo "==> $1 run ${i}/${REPEAT}: ${SEQ_TASKS} sequential tasks"
    loadgen -tasks "${SEQ_TASKS}" -sequential -images "${IMAGE}" -cmd "${TASK_CMD}" \
      -cpu 200 -mem 64 -label "${label}-seq" -out "${OUT}" 2>&1 | tee -a "${LOG}"
    echo "==> $1 run ${i}/${REPEAT}: burst of ${BURST_TASKS} tasks"
    loadgen -tasks "${BURST_TASKS}" -burst -linger 5s -images "${IMAGE}" -cmd "${TASK_CMD}" \
      -cpu "${BURST_CPU}" -mem 64 -label "${label}-burst" -out "${OUT}" 2>&1 | tee -a "${LOG}"
    sleep 3
  done
}

for scenario in ${SCENARIOS}; do
  run_scenario "${scenario}" b5
done

if [[ "${MODE}" == distributed && -n "${TUNED_SCENARIOS}" ]]; then
  netem_all_off
  on_exit reset_agents
  set_agents CLAIM_TIMEOUT="${TUNED_CLAIM_TIMEOUT}"
  for scenario in ${TUNED_SCENARIOS}; do
    run_scenario "${scenario}" b5-tuned
  done
fi

echo "==> B5 done, results in ${OUT}, summary of every run:"
grep -o 'label=.*' "${LOG}"
