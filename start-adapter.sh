
set -euo pipefail

DEVICES_CSV="${DEVICES_CSV:-0,1,2,3}"
MINERU_BASE_PORT="${MINERU_BASE_PORT:-30000}"
ADAPTER_BASE_PORT="${ADAPTER_BASE_PORT:-31000}"
DISPATCHER_PORT="${DISPATCHER_PORT:-8000}"
HOST="${HOST:-0.0.0.0}"

APP_CONFIG="${APP_CONFIG:-config.yaml}"
UVICORN_BIN="${UVICORN_BIN:-uvicorn}"
MINERU_BIN="${MINERU_BIN:-mineru}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG_DIR="${SCRIPT_DIR}/logs"
PID_DIR="${SCRIPT_DIR}/pids"
OUTPUT_ROOT="${SCRIPT_DIR}/output"

mkdir -p "${LOG_DIR}" "${PID_DIR}" "${OUTPUT_ROOT}"

start_bg () {
  local name="$1"; shift
  local logfile="${LOG_DIR}/${name}.log"
  echo "[START] ${name} -> ${logfile}"
  nohup "$@" >"${logfile}" 2>&1 &
  echo $! > "${PID_DIR}/${name}.pid"
}

IFS=',' read -r -a DEVICES <<< "${DEVICES_CSV}"


for idx in "${!DEVICES[@]}"; do
  mineru_port=$((MINERU_BASE_PORT + idx))
  adapter_port=$((ADAPTER_BASE_PORT + idx))
  name="adapter_${adapter_port}"

  start_bg "${name}" bash -lc \
    "export MINERU_BASE_URL=http://127.0.0.1:${mineru_port}; \
     export OUTPUT_ROOT='${OUTPUT_ROOT}'; \
     export MINERU_BIN='${MINERU_BIN}'; \
     ${UVICORN_BIN} adapter.main:app --host ${HOST} --port ${adapter_port}"
done



echo "[OK] started adapters "

