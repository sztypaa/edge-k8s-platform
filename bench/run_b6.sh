#!/usr/bin/env bash
# B6: what happens to the tasks when a part of the system fails. Each phase is a series of tasks
# (TASKS, RATE per second, one cluster alone can run all of them), and 5 s after its start:
#   none       - nothing, the reference for the other phases,
#   cut        - the last Raspberry Pi from WORKERS is cut off the network for CUT_TIME s,
#   restart    - it has its agent restarted,
#   stop       - it has its agent stopped for STOP_TIME s, longer than a task lease (2 min + 5 s),
#   dispatcher - the dispatcher is stopped for CUT_TIME s (only MODE=centralized, DRAB has none).
#   SSH_PASS=... TASK_CMD="..." ./bench/run_b6.sh
source "$(dirname "$0")/common.sh"
setup_ssh

FAULT_WORKER="${FAULT_WORKER:-${WORKERS[-1]}}"
if [[ "${MODE}" == centralized ]]; then
  PHASES="${PHASES:-none cut restart stop dispatcher}"
else
  PHASES="${PHASES:-none cut restart stop}"
fi
TASKS="${TASKS:-20}"
RATE="${RATE:-0.4}"
CPU="${CPU:-750}"
CUT_TIME="${CUT_TIME:-20}"
STOP_TIME="${STOP_TIME:-150}"
REPEAT="${REPEAT:-3}"
# loadgen keeps listening this long after the last response, so it sees the tasks
# that another cluster runs again after the lease of the failed one expires
LINGER="${LINGER:-150s}"
IMAGE="${REGISTRY}:light"
OUT="${RESULTS_DIR}/b6.csv"
LOG="${RESULTS_DIR}/b6_$(date +%Y%m%d_%H%M%S).log"

# The cut is undone on the Raspberry Pi itself, because during the cut ssh cannot reach it.
fault_cut() {
  local dev
  dev="$(netem_iface "${FAULT_WORKER}")"
  run_as_root "${FAULT_WORKER}" "nohup sh -c \"sleep 1; tc qdisc replace dev ${dev} root netem loss 100%; sleep ${CUT_TIME}; tc qdisc del dev ${dev} root\" >/dev/null 2>&1 </dev/null &"
  sleep $((CUT_TIME + 6))
}

fault_restart() {
  run_as_root "${FAULT_WORKER}" "systemctl restart ${AGENT_SERVICE}"
}

fault_stop() {
  run_as_root "${FAULT_WORKER}" "systemctl stop ${AGENT_SERVICE}"
  sleep "${STOP_TIME}"
  run_as_root "${FAULT_WORKER}" "systemctl start ${AGENT_SERVICE}"
}

fault_dispatcher() {
  stop_dispatcher
  sleep "${CUT_TIME}"
  start_dispatcher
}

fault_none() {
  true
}

phase() {
  local name="$1"
  echo "==> B6 ${name}, run $2/${REPEAT}"
  loadgen -tasks "${TASKS}" -rate "${RATE}" -linger "${LINGER}" -seed "$2" -images "${IMAGE}" -cmd "${TASK_CMD}" \
    -cpu "${CPU}" -mem 64 -label "b6-${name}" -out "${OUT}" 2>&1 | tee -a "${LOG}" &
  local load=$!
  sleep 5
  echo "==> $(date +%T) ${name}"
  "fault_${name}"
  wait "${load}"
  sleep 15
}

on_exit 'netem_off "${FAULT_WORKER}"'
on_exit 'run_as_root "${FAULT_WORKER}" "systemctl start ${AGENT_SERVICE}"'

echo "==> B6 warm-up: ${IMAGE} on every Raspberry Pi"
pull_images "${IMAGE}"
wait_for_kubelet

if [[ "${MODE}" == centralized ]]; then
  build_dispatcher
  start_dispatcher
fi

for i in $(seq 1 "${REPEAT}"); do
  for name in ${PHASES}; do
    phase "${name}" "${i}"
  done
done

echo "==> B6 done, results in ${OUT}, summary of every phase:"
grep -o 'label=.*' "${LOG}"
