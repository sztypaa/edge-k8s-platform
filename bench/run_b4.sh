#!/usr/bin/env bash
# B4: overhead of the system, run once with MODE=centralized (dispatcher running) and once with
# MODE=distributed. loadgen counts every MQTT message: first without tasks, then in a sequential
# series and in a burst.
#   TASK_CMD="..." ./bench/run_b4.sh
source "$(dirname "$0")/common.sh"

TASKS="${TASKS:-20}"
IDLE="${IDLE:-60s}"
BURST_CPU="${BURST_CPU:-1000}"
REPEAT="${REPEAT:-3}"
IMAGE="${REGISTRY}:light"
OUT="${RESULTS_DIR}/b4.csv"
LOG="${RESULTS_DIR}/b4_${MODE}_$(date +%Y%m%d_%H%M%S).log"

for i in $(seq 1 "${REPEAT}"); do
  echo "==> B4 ${MODE} run ${i}/${REPEAT}: ${IDLE} without tasks, then ${TASKS} sequential tasks"
  loadgen -idle "${IDLE}" -tasks "${TASKS}" -sequential -images "${IMAGE}" -cmd "${TASK_CMD}" \
    -cpu 200 -mem 64 -label "b4-${MODE}-seq" -out "${OUT}" 2>&1 | tee -a "${LOG}"
  echo "==> B4 ${MODE} run ${i}/${REPEAT}: burst of ${TASKS} tasks"
  loadgen -tasks "${TASKS}" -burst -images "${IMAGE}" -cmd "${TASK_CMD}" \
    -cpu "${BURST_CPU}" -mem 64 -label "b4-${MODE}-burst" -out "${OUT}" 2>&1 | tee -a "${LOG}"
  sleep 3
done

echo "==> B4 done, results in ${OUT}, summary of every run:"
grep -o 'label=.*' "${LOG}"
