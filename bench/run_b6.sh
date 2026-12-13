#!/usr/bin/env bash
# B6: what happens to the tasks when a cluster fails. Each phase is a series of tasks
# (TASKS, RATE per second), and 5 s after its start the last Raspberry Pi from WORKERS:
#   cut     - is cut off the network for CUT_TIME s (netem drops every outgoing packet),
#   restart - has its agent restarted,
#   stop    - has its agent stopped for STOP_TIME s, longer than a task lease (2 min + 5 s),
#   after   - nothing, checks that the cluster takes tasks again.
#   SSH_PASS=... TASK_CMD="..." ./bench/run_b6.sh
source "$(dirname "$0")/common.sh"
setup_ssh

FAULT_WORKER="${FAULT_WORKER:-${WORKERS[-1]}}"
TASKS="${TASKS:-15}"
RATE="${RATE:-1}"
CPU="${CPU:-1500}"
CUT_TIME="${CUT_TIME:-15}"
STOP_TIME="${STOP_TIME:-150}"
# loadgen keeps listening this long after the last response, so it sees the tasks
# that another cluster runs again after the lease of the failed one expires
LINGER="${LINGER:-150s}"
IMAGE="${REGISTRY}:light"
OUT="${RESULTS_DIR}/b6.csv"
LOG="${RESULTS_DIR}/b6_$(date +%Y%m%d_%H%M%S).log"

# Runs a command as root on FAULT_WORKER.
on_fault_worker() {
  printf '%s\n' "${SSH_PASS}" | ssh -o StrictHostKeyChecking=accept-new "${FAULT_WORKER}" "sudo -S -p '' sh -c '$1'"
}

broker_host="${BROKER:-tcp://192.168.1.120:1883}"
broker_host="${broker_host#*://}"
broker_host="${broker_host##*@}"
BROKER_IP="${BROKER_IP:-${broker_host%%:*}}"
if [[ "${BROKER_IP}" == localhost || "${BROKER_IP}" == 127.* ]]; then
  BROKER_IP=192.168.1.120
fi
IFACE="${NETEM_IFACE:-$(ssh -o StrictHostKeyChecking=accept-new "${FAULT_WORKER}" "ip -o route get ${BROKER_IP}" | sed -n 's/.* dev \([^ ]*\).*/\1/p')}"
if [[ -z "${IFACE}" ]]; then
  echo "No route from ${FAULT_WORKER} to ${BROKER_IP}, set NETEM_IFACE" >&2
  exit 1
fi

# The cut is undone on the Raspberry Pi itself, because during the cut ssh cannot reach it.
cut_network() {
  on_fault_worker "nohup sh -c \"sleep 1; tc qdisc replace dev ${IFACE} root netem loss 100%; sleep ${CUT_TIME}; tc qdisc del dev ${IFACE} root\" >/dev/null 2>&1 </dev/null &"
  sleep $((CUT_TIME + 6))
}

restart_agent() {
  on_fault_worker "systemctl restart k8s-mqtt-agent"
}

stop_agent() {
  on_fault_worker "systemctl stop k8s-mqtt-agent"
  sleep "${STOP_TIME}"
  on_fault_worker "systemctl start k8s-mqtt-agent"
}

# phase <name> <fault>: series of tasks, the fault starts 5 s after the first task
phase() {
  echo "==> B6 $1 (${FAULT_WORKER})"
  loadgen -tasks "${TASKS}" -rate "${RATE}" -linger "${LINGER}" -images "${IMAGE}" -cmd "${TASK_CMD}" \
    -cpu "${CPU}" -mem 64 -label "b6-$1" -out "${OUT}" 2>&1 | tee -a "${LOG}" &
  local load=$!
  sleep 5
  echo "==> $(date +%T) $1 on ${FAULT_WORKER}"
  $2
  wait "${load}"
  sleep 15
}

trap 'on_fault_worker "tc qdisc del dev ${IFACE} root 2>/dev/null; systemctl start k8s-mqtt-agent"; rm -f "${ASKPASS_SCRIPT}"' EXIT

phase cut cut_network
phase restart restart_agent
phase stop stop_agent
phase after true

echo "==> B6 done, results in ${OUT}, summary of every phase:"
grep -o 'label=.*' "${LOG}"
