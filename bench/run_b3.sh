#!/usr/bin/env bash
# B3: many short tasks at once, more than the clusters can fit. The tasks wait in the queue, so the
# result is how long it takes to finish all of them: fallback vs reauction (MODE=centralized)
# vs DRAB (MODE=distributed). Bids are collected for the same time in all of them.
#   TASK_CMD="..." SSH_PASS=... ./bench/run_b3.sh
source "$(dirname "$0")/common.sh"

STRATEGIES="${STRATEGIES:-fallback reauction}"
TASKS="${TASKS:-30}"
CPU="${CPU:-1000}"
REPEAT="${REPEAT:-5}"
QUEUE_TIMEOUT="${QUEUE_TIMEOUT:-120s}"
BIDDING_WINDOW="${BIDDING_WINDOW:-250ms}"
IMAGE="${REGISTRY}:light"
OUT="${RESULTS_DIR}/b3.csv"
LOG="${RESULTS_DIR}/b3_$(date +%Y%m%d_%H%M%S).log"

run_series() {
  for i in $(seq 1 "${REPEAT}"); do
    echo "==> B3 run ${i}/${REPEAT} ($1)"
    loadgen -tasks "${TASKS}" -burst -images "${IMAGE}" -cmd "${TASK_CMD}" \
      -cpu "${CPU}" -mem 128 -label "$1" -out "${OUT}" 2>&1 | tee -a "${LOG}"
    sleep 3
  done
}

setup_ssh
echo "==> B3 warm-up: ${IMAGE} on every Raspberry Pi"
pull_images "${IMAGE}"
wait_for_kubelet

if [[ "${MODE}" == distributed ]]; then
  on_exit reset_agents
  set_agents QUEUE_TIMEOUT="${QUEUE_TIMEOUT}" BIDDING_WINDOW="${BIDDING_WINDOW}"
  run_series drab
  echo "==> B3 done, results in ${OUT}"
  exit 0
fi

build_dispatcher
for strategy in ${STRATEGIES}; do
  start_dispatcher -strategy="${strategy}" -bidding-window="${BIDDING_WINDOW}" -queue-timeout="${QUEUE_TIMEOUT}"
  run_series "${strategy}"
done

start_dispatcher
echo "==> B3 done, results in ${OUT} (dispatcher restarted with the default settings)"
