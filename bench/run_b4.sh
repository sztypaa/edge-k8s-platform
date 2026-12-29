#!/usr/bin/env bash
# B4: overhead of the system, run once with MODE=centralized and once with MODE=distributed.
# loadgen counts every MQTT message: first without tasks, then in a sequential series and in a burst.
# The dispatcher is tested with its default bidding window and with the one used by DRAB, because
# otherwise the assignment times would show only the difference of the settings.
#   TASK_CMD="..." ./bench/run_b4.sh
source "$(dirname "$0")/common.sh"

TASKS="${TASKS:-20}"
BURST_TASKS="${BURST_TASKS:-10}"
IDLE="${IDLE:-60s}"
BURST_CPU="${BURST_CPU:-1000}"
REPEAT="${REPEAT:-5}"
WINDOWS="${WINDOWS:-1s 250ms}"
IMAGE="${REGISTRY}:light"
OUT="${RESULTS_DIR}/b4.csv"
LOG="${RESULTS_DIR}/b4_n${CLUSTERS}_$(date +%Y%m%d_%H%M%S).log"

run_series() {
  local label="b4-n${CLUSTERS}-$1" idle="${IDLE}"
  for i in $(seq 1 "${REPEAT}"); do
    echo "==> B4 $1 run ${i}/${REPEAT}: ${TASKS} sequential tasks"
    loadgen -idle "${idle}" -tasks "${TASKS}" -sequential -images "${IMAGE}" -cmd "${TASK_CMD}" \
      -cpu 200 -mem 64 -label "${label}-seq" -out "${OUT}" 2>&1 | tee -a "${LOG}"
    echo "==> B4 $1 run ${i}/${REPEAT}: burst of ${BURST_TASKS} tasks"
    loadgen -tasks "${BURST_TASKS}" -burst -images "${IMAGE}" -cmd "${TASK_CMD}" \
      -cpu "${BURST_CPU}" -mem 64 -label "${label}-burst" -out "${OUT}" 2>&1 | tee -a "${LOG}"
    idle=0s
    sleep 3
  done
}

if [[ "${MODE}" == distributed ]]; then
  run_series drab
else
  build_dispatcher
  for window in ${WINDOWS}; do
    start_dispatcher -bidding-window="${window}"
    run_series "central-${window}"
  done
  start_dispatcher
fi

echo "==> B4 done, results in ${OUT}, summary of every run:"
grep -o 'label=.*' "${LOG}"
