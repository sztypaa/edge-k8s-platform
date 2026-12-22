#!/usr/bin/env bash
# B7: does the reliability objective function send fewer tasks to a cluster with a bad link?
# The last Raspberry Pi from WORKERS is declared as unstable and loses the network for DOWN_TIME s
# every PERIOD s. The same tasks are submitted with the legacy and the reliability objective.
#   SSH_PASS=... TASK_CMD="..." ./bench/run_b7.sh
source "$(dirname "$0")/common.sh"
setup_ssh

OBJECTIVES="${OBJECTIVES:-legacy reliability}"
FAULT_WORKER="${FAULT_WORKER:-${WORKERS[-1]}}"
TASKS="${TASKS:-30}"
RATE="${RATE:-0.4}"
CPU="${CPU:-750}"
DOWN_TIME="${DOWN_TIME:-10}"
PERIOD="${PERIOD:-30}"
REPEAT="${REPEAT:-5}"
IMAGE="${REGISTRY}:light"
OUT="${RESULTS_DIR}/b7.csv"
HISTORY=/tmp/bench_task_history.log

# Runs on the Raspberry Pi itself, because during a break ssh cannot reach it.
unstable_link() {
  local dev breaks
  dev="$(netem_iface "${FAULT_WORKER}")"
  breaks="$(seq -s ' ' 1 "$1")"
  run_as_root "${FAULT_WORKER}" "nohup sh -c \"for i in ${breaks}; do sleep $((PERIOD - DOWN_TIME)); tc qdisc replace dev ${dev} root netem loss 100%; sleep ${DOWN_TIME}; tc qdisc del dev ${dev} root; done\" >/dev/null 2>&1 </dev/null &"
}

# The tasks are submitted only to the other clusters, so the bad link affects a task only when it runs there.
if [[ "${MODE}" == distributed ]]; then
  agents=()
  for worker in "${WORKERS[@]}"; do
    [[ "${worker}" == "${FAULT_WORKER}" ]] || agents+=("http://${worker#*@}:${AGENT_PORT:-8080}")
  done
  DISPATCHER="$(IFS=,; echo "${agents[*]}")"
fi

on_exit reset_agents
on_exit 'netem_off "${FAULT_WORKER}"'

echo "==> B7 warm-up: ${IMAGE} on every Raspberry Pi"
pull_images "${IMAGE}"
wait_for_kubelet

breaks="$(awk -v n="${TASKS}" -v r="${RATE}" -v p="${PERIOD}" 'BEGIN { print int(n / r / p + 0.999) }')"
for i in $(seq 1 "${REPEAT}"); do
  for objective in ${OBJECTIVES}; do
    echo "==> B7 run ${i}/${REPEAT}, objective ${objective}"
    for worker in "${WORKERS[@]}"; do
      link=wired
      [[ "${worker}" == "${FAULT_WORKER}" ]] && link=unstable
      run_as_root "${worker}" "rm -f ${HISTORY}"
      set_agent "${worker}" OBJECTIVE_FUNCTION="${objective}" LINK_QUALITY="${link}" SUCCESS_HISTORY_FILE="${HISTORY}"
    done
    sleep 5
    unstable_link "${breaks}"
    start="$(date +%s)"
    loadgen -tasks "${TASKS}" -rate "${RATE}" -seed "${i}" -images "${IMAGE}" -cmd "${TASK_CMD}" \
      -cpu "${CPU}" -mem 64 -label "b7-${objective}" -out "${OUT}"
    left=$((start + breaks * PERIOD + 5 - $(date +%s)))
    if ((left > 0)); then sleep "${left}"; fi
  done
done
echo "==> B7 done, results in ${OUT}"
