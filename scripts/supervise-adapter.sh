#!/usr/bin/env bash
set -uo pipefail

if [[ $# -lt 5 ]]; then
  echo "usage: $0 <uvicorn_bin> <app_module> <host> <port> <restart_delay_sec>"
  exit 2
fi

UVICORN_BIN="$1"
APP_MODULE="$2"
HOST="$3"
PORT="$4"
RESTART_DELAY_SEC="$5"
CHILD_PID=""
STOPPING=0

log() {
  echo "$(date '+%Y-%m-%d %H:%M:%S') [SUPERVISOR] $*"
}

on_stop() {
  STOPPING=1
  log "stop signal received: port=${PORT}"
  if [[ -n "${CHILD_PID}" ]] && kill -0 "${CHILD_PID}" >/dev/null 2>&1; then
    kill "${CHILD_PID}" >/dev/null 2>&1 || true
    wait "${CHILD_PID}" >/dev/null 2>&1 || true
  fi
  log "supervisor stopped: port=${PORT}"
  exit 0
}

trap on_stop TERM INT

while true; do
  log "starting adapter: port=${PORT} host=${HOST} app=${APP_MODULE}"
  "${UVICORN_BIN}" "${APP_MODULE}" --host "${HOST}" --port "${PORT}" --no-access-log &
  CHILD_PID="$!"

  wait "${CHILD_PID}"
  exit_code="$?"
  signal="none"
  if [[ "${exit_code}" -gt 128 ]]; then
    signal="$((exit_code - 128))"
  fi
  log "adapter exited: port=${PORT} pid=${CHILD_PID} exit_code=${exit_code} signal=${signal}"
  CHILD_PID=""

  if [[ "${STOPPING}" == "1" ]]; then
    exit 0
  fi

  sleep "${RESTART_DELAY_SEC}"
done

