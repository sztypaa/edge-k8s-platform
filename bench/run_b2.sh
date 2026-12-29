#!/usr/bin/env bash
# B2: how the weight of the image in the objective function changes the share of warm starts
# and the response time. The same sequences of tasks are submitted for every weight.
# Before every series fn-a and fn-b are placed on the first Raspberry Pi and fn-c and fn-d
# on the second one. A series is short, because after the first pull the image is on both nodes.
# The legacy objective (CPU, memory, image) is used, so nothing else affects the choice.
#   TASK_CMD="..." SSH_PASS=... ./bench/run_b2.sh
source "$(dirname "$0")/common.sh"
setup_ssh

WEIGHTS="${WEIGHTS:-0 0.1 0.4}"
TASKS="${TASKS:-12}"
RATE="${RATE:-0.2}"
REPEAT="${REPEAT:-10}"
CPU="${CPU:-1500}"
OUT="${RESULTS_DIR}/b2.csv"
FN_A="${REGISTRY}:fn-a"
FN_B="${REGISTRY}:fn-b"
FN_C="${REGISTRY}:fn-c"
FN_D="${REGISTRY}:fn-d"

on_exit reset_agents

for i in $(seq 1 "${REPEAT}"); do
  for weight in ${WEIGHTS}; do
    echo "==> B2 run ${i}/${REPEAT}, image weight ${weight}"
    set_agents OBJECTIVE_FUNCTION=legacy SCORE_WEIGHT_IMAGE="${weight}"
    remove_images "${FN_A}" "${FN_B}" "${FN_C}" "${FN_D}"
    pull_images_on "${WORKERS[0]}" "${FN_A}" "${FN_B}"
    pull_images_on "${WORKERS[1]}" "${FN_C}" "${FN_D}"
    wait_for_kubelet
    loadgen -tasks "${TASKS}" -rate "${RATE}" -images "${FN_A},${FN_B},${FN_C},${FN_D}" -zipf 0.75 -seed "${i}" \
      -cmd "${TASK_CMD}" -cpu "${CPU}" -mem 128 -label "b2-w${weight//./-}" -out "${OUT}"
  done
done
echo "==> B2 done, results in ${OUT}"
