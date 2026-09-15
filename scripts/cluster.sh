#!/usr/bin/env bash
# Starts, stops, and inspects a local three-broker cluster.
#
#   scripts/cluster.sh start        build and launch brokers 1-3
#   scripts/cluster.sh stop         stop all three
#   scripts/cluster.sh kill 2       kill just broker 2 (for failure demos)
#   scripts/cluster.sh start 2      bring broker 2 back; it backfills from the leaders
#   scripts/cluster.sh status       show what is running
#   scripts/cluster.sh clean        stop everything and delete the logs on disk
set -euo pipefail

cd "$(dirname "$0")/.."
BROKERS=(1 2 3)
RUN_DIR=".run"
LOG_DIR="logs"
BIN="target/release/relay-broker"

mkdir -p "$RUN_DIR" "$LOG_DIR"

build() {
  if [ ! -x "$BIN" ] || [ -n "$(find crates -newer "$BIN" -name '*.rs' -print -quit 2>/dev/null)" ]; then
    echo "building..."
    cargo build --release --bin relay-broker
  fi
}

pid_file() { echo "$RUN_DIR/broker-$1.pid"; }

is_running() {
  local pid_file; pid_file=$(pid_file "$1")
  [ -f "$pid_file" ] && kill -0 "$(cat "$pid_file")" 2>/dev/null
}

start_one() {
  local id=$1
  if is_running "$id"; then
    echo "broker $id already running (pid $(cat "$(pid_file "$id")"))"
    return
  fi
  "$BIN" --config "config/broker-$id.json" >"$LOG_DIR/broker-$id.log" 2>&1 &
  echo $! > "$(pid_file "$id")"
  echo "broker $id started (pid $!), logging to $LOG_DIR/broker-$id.log"
}

stop_one() {
  local id=$1
  local pid_file; pid_file=$(pid_file "$id")
  if is_running "$id"; then
    kill "$(cat "$pid_file")" 2>/dev/null || true
    echo "broker $id stopped"
  else
    echo "broker $id was not running"
  fi
  rm -f "$pid_file"
}

# SIGKILL rather than SIGTERM: no graceful shutdown, which is the point when
# demonstrating that acknowledged writes survive anyway.
kill_one() {
  local id=$1
  local pid_file; pid_file=$(pid_file "$id")
  if is_running "$id"; then
    kill -9 "$(cat "$pid_file")" 2>/dev/null || true
    echo "broker $id killed (SIGKILL, no clean shutdown)"
  else
    echo "broker $id was not running"
  fi
  rm -f "$pid_file"
}

targets() { if [ $# -gt 0 ]; then echo "$@"; else echo "${BROKERS[@]}"; fi; }

case "${1:-}" in
  start)
    shift || true
    build
    for id in $(targets "$@"); do start_one "$id"; done
    sleep 1
    ;;
  stop)
    shift || true
    for id in $(targets "$@"); do stop_one "$id"; done
    ;;
  kill)
    shift || true
    for id in $(targets "$@"); do kill_one "$id"; done
    ;;
  restart)
    shift || true
    build
    for id in $(targets "$@"); do stop_one "$id"; start_one "$id"; done
    ;;
  status)
    for id in "${BROKERS[@]}"; do
      if is_running "$id"; then
        echo "broker $id  running  pid $(cat "$(pid_file "$id")")"
      else
        echo "broker $id  stopped"
      fi
    done
    ;;
  clean)
    for id in "${BROKERS[@]}"; do stop_one "$id"; done
    rm -rf data "$LOG_DIR" "$RUN_DIR"
    echo "removed data/, logs/ and $RUN_DIR/"
    ;;
  *)
    sed -n '2,12p' "$0" | sed 's/^# \{0,1\}//'
    exit 1
    ;;
esac
