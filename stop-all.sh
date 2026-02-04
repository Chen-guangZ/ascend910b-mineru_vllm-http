#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PID_DIR="${PID_DIR:-${SCRIPT_DIR}/pids}"
STOP_TIMEOUT_SEC="${STOP_TIMEOUT_SEC:-15}"
DEVICES_CSV="${DEVICES_CSV:-0,1,2,3}"
MINERU_BASE_PORT="${MINERU_BASE_PORT:-30000}"
ADAPTER_BASE_PORT="${ADAPTER_BASE_PORT:-31000}"

shopt -s nullglob

is_running() {
  local pid="$1"
  kill -0 "${pid}" >/dev/null 2>&1
}

force_stop_port() {
  local port="$1"
  local label="$2"
  if ! command -v pkill >/dev/null 2>&1; then
    return 0
  fi

  # Try common command patterns for this project.
  local hit=0
  if pkill -f "adapter.main:app.*--port ${port}" >/dev/null 2>&1; then hit=1; fi
  if pkill -f "mineru-openai-server.*--port ${port}" >/dev/null 2>&1; then hit=1; fi
  if pkill -f "mineru_openai_server.*--port ${port}" >/dev/null 2>&1; then hit=1; fi
  if [[ "${hit}" == "1" ]]; then
    echo "[CLEAN] fallback stop by port ${port} (${label})"
  fi
}

stop_one() {
  local pid_file="$1"
  local name
  name="$(basename "${pid_file}" .pid)"
  local pid
  pid="$(cat "${pid_file}" 2>/dev/null || true)"

  if [[ -z "${pid}" ]]; then
    echo "[CLEAN] empty pid file: ${pid_file}"
    rm -f "${pid_file}"
    return 0
  fi

  if ! is_running "${pid}"; then
    echo "[CLEAN] ${name} not running (pid=${pid})"
    rm -f "${pid_file}"
    return 0
  fi

  echo "[STOP] ${name} (pid=${pid})"
  kill "${pid}" >/dev/null 2>&1 || true

  local i
  for ((i=0; i<STOP_TIMEOUT_SEC; i++)); do
    if ! is_running "${pid}"; then
      rm -f "${pid_file}"
      echo "[OK] ${name} stopped"
      return 0
    fi
    sleep 1
  done

  echo "[KILL] ${name} still running, force kill"
  kill -9 "${pid}" >/dev/null 2>&1 || true
  rm -f "${pid_file}"
}

if [[ ! -d "${PID_DIR}" ]]; then
  echo "[OK] no pid dir: ${PID_DIR}"
  exit 0
fi

# Stop order: adapters -> mineru backends
for f in "${PID_DIR}"/adapter_*.pid; do
  stop_one "${f}"
done

for f in "${PID_DIR}"/mineru_*.pid; do
  stop_one "${f}"
done

# Fallback: clear leftovers by known port ranges.
IFS=',' read -r -a DEVICES <<< "${DEVICES_CSV}"
for idx in "${!DEVICES[@]}"; do
  mineru_port=$((MINERU_BASE_PORT + idx))
  adapter_port=$((ADAPTER_BASE_PORT + idx))
  force_stop_port "${adapter_port}" "adapter"
  force_stop_port "${mineru_port}" "mineru"
done

echo "[OK] all managed services stopped"
