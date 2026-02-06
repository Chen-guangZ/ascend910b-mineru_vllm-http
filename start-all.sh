#!/usr/bin/env bash
set -euo pipefail

DEVICES_CSV="${DEVICES_CSV:-0,1,2,3}"
MINERU_BASE_PORT="${MINERU_BASE_PORT:-30000}"
ADAPTER_BASE_PORT="${ADAPTER_BASE_PORT:-31000}"
HOST="${HOST:-0.0.0.0}"

ENGINE="${ENGINE:-vllm}"
MEM_UTIL="${MEM_UTIL:-0.8}"
MAX_NUM_BATCHED_TOKENS="${MAX_NUM_BATCHED_TOKENS:-8192}"
MAX_NUM_SEQS="${MAX_NUM_SEQS:-256}"
MAX_SEQ_LEN="${MAX_SEQ_LEN:-16384}"
MINERU_EXTRA_ARGS="${MINERU_EXTRA_ARGS:-}"
MINERU_SERVER_BIN="${MINERU_SERVER_BIN:-mineru-openai-server}"
UVICORN_BIN="${UVICORN_BIN:-uvicorn}"
MINERU_WARMUP_SEC="${MINERU_WARMUP_SEC:-2}"
ADAPTER_RESTART_DELAY_SEC="${ADAPTER_RESTART_DELAY_SEC:-2}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG_DIR="${SCRIPT_DIR}/logs"
PID_DIR="${SCRIPT_DIR}/pids"
OUTPUT_ROOT="${SCRIPT_DIR}/output"
SUPERVISOR_SCRIPT="${SCRIPT_DIR}/scripts/supervise-adapter.sh"

cd "${SCRIPT_DIR}"

mkdir -p "${LOG_DIR}" "${PID_DIR}" "${OUTPUT_ROOT}"

if [[ ! -f "${SUPERVISOR_SCRIPT}" ]]; then
  echo "[ERR] supervisor script not found: ${SUPERVISOR_SCRIPT}"
  exit 1
fi

is_running() {
  local pid="$1"
  kill -0 "${pid}" >/dev/null 2>&1
}

start_bg() {
  local name="$1"; shift
  local pid_file="${PID_DIR}/${name}.pid"
  local log_file="${LOG_DIR}/${name}.log"

  if [[ -f "${pid_file}" ]]; then
    local old_pid
    old_pid="$(cat "${pid_file}")"
    if [[ -n "${old_pid}" ]] && is_running "${old_pid}"; then
      echo "[SKIP] ${name} already running (pid=${old_pid})"
      return 0
    fi
    rm -f "${pid_file}"
  fi

  echo "[START] ${name} -> ${log_file}"
  nohup "$@" >"${log_file}" 2>&1 &
  echo "$!" > "${pid_file}"
}

IFS=',' read -r -a DEVICES <<< "${DEVICES_CSV}"

if [[ "${#DEVICES[@]}" -eq 0 ]]; then
  echo "[ERR] DEVICES_CSV is empty"
  exit 1
fi

for idx in "${!DEVICES[@]}"; do
  dev_id="${DEVICES[$idx]//[[:space:]]/}"
  mineru_port=$((MINERU_BASE_PORT + idx))
  name="mineru_${mineru_port}"

  start_bg "${name}" bash -lc \
    "export ASCEND_RT_VISIBLE_DEVICES='${dev_id}'; \
     export DEVICE_ID='${dev_id}'; \
     exec ${MINERU_SERVER_BIN} --engine ${ENGINE} --port ${mineru_port} --gpu-memory-utilization ${MEM_UTIL} \
       --max-num-batched-tokens ${MAX_NUM_BATCHED_TOKENS} \
       --max-num-seqs ${MAX_NUM_SEQS} \
       --max-model-len=${MAX_SEQ_LEN} \
       ${MINERU_EXTRA_ARGS}"
done

if [[ "${MINERU_WARMUP_SEC}" -gt 0 ]]; then
  echo "[WAIT] warmup ${MINERU_WARMUP_SEC}s for mineru backends..."
  sleep "${MINERU_WARMUP_SEC}"
fi

for idx in "${!DEVICES[@]}"; do
  mineru_port=$((MINERU_BASE_PORT + idx))
  adapter_port=$((ADAPTER_BASE_PORT + idx))
  name="adapter_${adapter_port}"

  start_bg "${name}" bash -lc \
    "export MINERU_BASE_URL=http://127.0.0.1:${mineru_port}; \
     export OUTPUT_ROOT='${OUTPUT_ROOT}'; \
     export PYTHONFAULTHANDLER=1; \
     export ADAPTER_FAULT_DUMP_FILE='${LOG_DIR}/adapter_${adapter_port}.fault.log'; \
     exec bash '${SUPERVISOR_SCRIPT}' '${UVICORN_BIN}' 'adapter.main:app' '${HOST}' '${adapter_port}' '${ADAPTER_RESTART_DELAY_SEC}'"
done

echo "[OK] started services"
echo "      mineru ports:  ${MINERU_BASE_PORT}..$((MINERU_BASE_PORT + ${#DEVICES[@]} - 1))"
echo "      adapter ports: ${ADAPTER_BASE_PORT}..$((ADAPTER_BASE_PORT + ${#DEVICES[@]} - 1))"
