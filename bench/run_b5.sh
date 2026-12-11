#!/usr/bin/env bash
# B5: impact of network conditions between the clusters, scenarios taken from
# Michalke et al. 2025 (Evaluating the Impact of Inter-Cluster Communications in Edge Computing).
# For every scenario netem adds delay, jitter and packet loss on the Raspberry Pi network interface,
# then a sequential series measures response times and a burst checks double executions.
#   SSH_PASS=... TASK_CMD="..." ./bench/run_b5.sh
source "$(dirname "$0")/common.sh"
setup_ssh

SCENARIOS="${SCENARIOS:-lcl edg2.5 edg5 edg10 edg15 edg20 edg100}"
SEQ_TASKS="${SEQ_TASKS:-20}"
BURST_TASKS="${BURST_TASKS:-10}"
BURST_CPU="${BURST_CPU:-1000}"
REPEAT="${REPEAT:-3}"
IMAGE="${REGISTRY}:light"
OUT="${RESULTS_DIR}/b5.csv"
LOG="${RESULTS_DIR}/b5_$(date +%Y%m%d_%H%M%S).log"

# Scenario name -> "delay jitter loss" added on every Raspberry Pi (Table III in the paper).
# edg100 is extrapolated the same way (delay = RTT/2, jitter = RTT/10, loss = 0.008% per ms of RTT)
# to reach the timing windows of the distributed agents (CLAIM_WINDOW = 100 ms).
scenario_params() {
  case "$1" in
    lcl)    echo "0 0 0" ;;
    edg2.5) echo "1.25 0.25 0.02" ;;
    edg5)   echo "2.5 0.5 0.04" ;;
    edg10)  echo "5 1 0.08" ;;
    edg15)  echo "7.5 1.5 0.12" ;;
    edg20)  echo "10 2 0.16" ;;
    edg100) echo "50 10 0.8" ;;
    *) echo "Unknown scenario $1" >&2; exit 1 ;;
  esac
}

# netem_on <worker> <delay ms> <jitter ms> <loss %>; delay 0 removes netem.
# The interface is the one the Raspberry Pi uses to reach the broker (NETEM_IFACE overrides it).
netem_on() {
  local worker="$1" delay="$2" jitter="$3" loss="$4"
  printf '%s\n' "${SSH_PASS}" | ssh -o StrictHostKeyChecking=accept-new "${worker}" "
    IFS= read -r PW
    dev='${NETEM_IFACE:-}'
    if [ -z \"\${dev}\" ]; then
      dev=\$(ip -o route get ${BROKER_IP} | sed -n 's/.* dev \([^ ]*\).*/\1/p')
    fi
    if [ -z \"\${dev}\" ]; then
      echo \"  \$(hostname): no route to ${BROKER_IP}, set NETEM_IFACE\" >&2
      exit 1
    fi
    if [ '${delay}' = 0 ]; then
      printf '%s\n' \"\${PW}\" | sudo -S -p '' tc qdisc del dev \"\${dev}\" root 2>/dev/null || true
    elif ! printf '%s\n' \"\${PW}\" | sudo -S -p '' tc qdisc replace dev \"\${dev}\" root netem delay ${delay}ms ${jitter}ms loss ${loss}%; then
      echo \"  \$(hostname): tc netem failed (is the sch_netem kernel module available?)\" >&2
      exit 1
    fi
    echo \"  \$(hostname) \${dev}: \$(tc qdisc show dev \"\${dev}\" | head -1)\"
  "
}

netem_all() {
  for worker in "${WORKERS[@]}"; do
    netem_on "${worker}" "$@"
  done
}

broker_host="${BROKER:-tcp://192.168.1.120:1883}"
broker_host="${broker_host#*://}"
broker_host="${broker_host##*@}"
BROKER_IP="${BROKER_IP:-${broker_host%%:*}}"
if [[ "${BROKER_IP}" == localhost || "${BROKER_IP}" == 127.* ]]; then
  BROKER_IP=192.168.1.120
fi

trap 'echo "==> removing netem"; netem_all 0 0 0; rm -f "${ASKPASS_SCRIPT}"' EXIT

echo "==> B5 warm-up: ${IMAGE} on every Raspberry Pi"
pull_images "${IMAGE}"
# kubelet reports a freshly pulled image with a delay of up to about a minute
sleep 45

for scenario in ${SCENARIOS}; do
  read -r delay jitter loss <<< "$(scenario_params "${scenario}")"
  label="b5-${scenario//./-}"
  echo "==> B5 ${scenario}: +${delay} ms, jitter ${jitter} ms, loss ${loss}%"
  netem_all "${delay}" "${jitter}" "${loss}"

  for i in $(seq 1 "${REPEAT}"); do
    echo "==> ${scenario} run ${i}/${REPEAT}: ${SEQ_TASKS} sequential tasks"
    loadgen -tasks "${SEQ_TASKS}" -sequential -images "${IMAGE}" -cmd "${TASK_CMD}" \
      -cpu 200 -mem 64 -label "${label}-seq" -out "${OUT}" 2>&1 | tee -a "${LOG}"
    echo "==> ${scenario} run ${i}/${REPEAT}: burst of ${BURST_TASKS} tasks"
    loadgen -tasks "${BURST_TASKS}" -burst -linger 5s -images "${IMAGE}" -cmd "${TASK_CMD}" \
      -cpu "${BURST_CPU}" -mem 64 -label "${label}-burst" -out "${OUT}" 2>&1 | tee -a "${LOG}"
    sleep 3
  done
done

echo "==> B5 done, results in ${OUT}, summary of every run:"
grep -o 'label=.*' "${LOG}"
