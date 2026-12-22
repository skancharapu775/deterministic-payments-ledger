#!/usr/bin/env bash
# Shared shard lifecycle for bench scripts (bash 3.2+).
# Set ROOT, SHARDS, BASE_PORT before sourcing.

BENCH_SHARD_PIDS=()
BENCH_LOADGEN_PIDS=()
BENCH_ADDRS=()
BENCH_ADDRS_CSV=""

bench_kill_stale() {
  local port base_port="${BASE_PORT:-50051}" shards="${SHARDS:-4}"
  if [[ -n "${ROOT:-}" ]]; then
    pkill -f "${ROOT}/bin/shard" 2>/dev/null || true
    pkill -f "${ROOT}/bin/loadgen" 2>/dev/null || true
  fi
  for ((port = base_port; port < base_port + shards; port++)); do
    if command -v lsof >/dev/null 2>&1; then
      lsof -ti :"$port" 2>/dev/null | xargs kill -9 2>/dev/null || true
    fi
  done
  sleep 0.4
}

bench_cleanup() {
  local pid
  for pid in "${BENCH_LOADGEN_PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
  done
  for pid in "${BENCH_SHARD_PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
  done
  BENCH_LOADGEN_PIDS=()
  BENCH_SHARD_PIDS=()
  wait 2>/dev/null || true
  if [[ -n "${ROOT:-}" ]]; then
    pkill -f "${ROOT}/bin/loadgen" 2>/dev/null || true
    pkill -f "${ROOT}/bin/shard" 2>/dev/null || true
  fi
}

# Starts shards; sets BENCH_ADDRS, BENCH_ADDRS_CSV, BENCH_SHARD_PIDS.
# Optional: SHARD_0_EXTRA_ARGS=( -pprof 127.0.0.1:6070 ) for shard 0 only.
bench_start_shards() {
  local log_dir="${1:-/dev/null}"
  bench_kill_stale
  BENCH_SHARD_PIDS=()
  BENCH_ADDRS=()
  local i port addr
  for ((i = 0; i < SHARDS; i++)); do
    port=$((BASE_PORT + i))
    addr="127.0.0.1:${port}"
    BENCH_ADDRS+=("$addr")
    local -a extra=()
    if (( i == 0 )) && declare -p SHARD_0_EXTRA_ARGS &>/dev/null; then
      extra=("${SHARD_0_EXTRA_ARGS[@]}")
    fi
    if [[ ${#extra[@]} -gt 0 ]]; then
      "$ROOT/bin/shard" \
        -shard-id "$i" \
        -num-shards "$SHARDS" \
        -accounts-per-shard "${ACCOUNTS_PER_SHARD:-1000}" \
        -starting-balance "${STARTING_BALANCE:-10000000}" \
        -addr "$addr" \
        "${extra[@]}" \
        >"${log_dir}/shard-${i}.log" 2>&1 &
    else
      "$ROOT/bin/shard" \
        -shard-id "$i" \
        -num-shards "$SHARDS" \
        -accounts-per-shard "${ACCOUNTS_PER_SHARD:-1000}" \
        -starting-balance "${STARTING_BALANCE:-10000000}" \
        -addr "$addr" \
        >"${log_dir}/shard-${i}.log" 2>&1 &
    fi
    BENCH_SHARD_PIDS+=("$!")
  done
  BENCH_ADDRS_CSV=$(IFS=,; echo "${BENCH_ADDRS[*]}")
  if ! "$ROOT/bin/wait-shards" \
    -addrs "$BENCH_ADDRS_CSV" \
    -num-shards "$SHARDS" \
    -accounts-per-shard "${ACCOUNTS_PER_SHARD:-1000}" \
    -timeout "${WAIT_SHARDS_TIMEOUT:-45s}"; then
    echo "bench: shard health check failed (Balance probe)" >&2
    exit 1
  fi
}