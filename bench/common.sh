#!/usr/bin/env bash
# Shared process lifecycle for bench scripts (bash 3.2+).
# Set ROOT, SHARDS, BASE_PORT before sourcing.

BENCH_SHARD_PIDS=()
BENCH_LOADGEN_PIDS=()
BENCH_EXTRA_PIDS=()
BENCH_ADDRS=()
BENCH_ADDRS_CSV=""
BENCH_COORD_ADDRS=()
BENCH_COORD_CSV=""

bench_kill_stale() {
  local port base_port="${BASE_PORT:-50051}" shards="${SHARDS:-4}"
  local seq_port="${SEQUENCER_PORT:-50081}"
  local coord_port="${COORD_BASE_PORT:-50071}"
  local coords="${COORDINATORS:-2}"
  local max_coords=$(( coords > 16 ? coords : 16 ))
  if [[ -n "${ROOT:-}" ]]; then
    pkill -f "${ROOT}/bin/shard" 2>/dev/null || true
    pkill -f "${ROOT}/bin/loadgen" 2>/dev/null || true
    pkill -f "${ROOT}/bin/sequencer" 2>/dev/null || true
    pkill -f "${ROOT}/bin/coordinator" 2>/dev/null || true
  fi
  local replica_span=$(( shards * 3 ))
  for ((port = base_port; port < base_port + replica_span; port++)); do
    if command -v lsof >/dev/null 2>&1; then
      lsof -ti :"$port" 2>/dev/null | xargs kill -9 2>/dev/null || true
    fi
  done
  if command -v lsof >/dev/null 2>&1; then
    lsof -ti :"$seq_port" 2>/dev/null | xargs kill -9 2>/dev/null || true
    lsof -ti :"$((seq_port + 1))" 2>/dev/null | xargs kill -9 2>/dev/null || true
    lsof -ti :"$((seq_port + 2))" 2>/dev/null | xargs kill -9 2>/dev/null || true
    for ((port = coord_port; port < coord_port + max_coords; port++)); do
      lsof -ti :"$port" 2>/dev/null | xargs kill -9 2>/dev/null || true
    done
  fi
  sleep 0.4
}

# Stops the sequencer or coordinators but leaves shards (and their state)
# running for the checker. SIGTERM lets each process finish in-flight
# handlers; anything still alive after STOP_GRACE_SEC is killed. Killing a
# coordinator mid-commit is a coordinator crash, which can leave a debit
# without its credit (no coordinator recovery yet), so the grace is long.
# Sets BENCH_FORCED_STOP=1 if a kill was needed.
bench_stop_extras() {
  local grace="${STOP_GRACE_SEC:-120}" pid alive i
  BENCH_FORCED_STOP=0
  for pid in "${BENCH_EXTRA_PIDS[@]:-}"; do
    [[ -n "$pid" ]] && kill -TERM "$pid" 2>/dev/null || true
  done
  for ((i = 0; i < grace * 10; i++)); do
    alive=0
    for pid in "${BENCH_EXTRA_PIDS[@]:-}"; do
      if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
        alive=1
      fi
    done
    (( alive == 0 )) && break
    sleep 0.1
  done
  for pid in "${BENCH_EXTRA_PIDS[@]:-}"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      echo "bench: pid $pid did not stop within ${grace}s; killing it (a killed coordinator may leave a transfer half-committed)" >&2
      kill -KILL "$pid" 2>/dev/null || true
      BENCH_FORCED_STOP=1
    fi
  done
  BENCH_EXTRA_PIDS=()
}

bench_cleanup() {
  local pid
  for pid in "${BENCH_LOADGEN_PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
  done
  for pid in "${BENCH_EXTRA_PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
  done
  for pid in "${BENCH_SHARD_PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
  done
  BENCH_LOADGEN_PIDS=()
  BENCH_EXTRA_PIDS=()
  BENCH_SHARD_PIDS=()
  wait 2>/dev/null || true
  if [[ -n "${ROOT:-}" ]]; then
    pkill -f "${ROOT}/bin/loadgen" 2>/dev/null || true
    pkill -f "${ROOT}/bin/sequencer" 2>/dev/null || true
    pkill -f "${ROOT}/bin/coordinator" 2>/dev/null || true
    pkill -f "${ROOT}/bin/shard" 2>/dev/null || true
  fi
}

bench_wait_tcp() {
  local addr="$1"
  local tries="${2:-100}"
  local host="${addr%:*}"
  local port="${addr##*:}"
  local i
  for ((i = 0; i < tries; i++)); do
    if nc -z "$host" "$port" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "bench: timed out waiting for $addr" >&2
  return 1
}

# Starts shards; sets BENCH_ADDRS, BENCH_ADDRS_CSV, BENCH_SHARD_PIDS.
# Optional: SHARD_0_EXTRA_ARGS=( -pprof 127.0.0.1:6070 ) for shard 0 only.
# MODE, INJECT_DELAY, ACCOUNTS_PER_SHARD, STARTING_BALANCE are read from the environment.
bench_start_shards() {
  local log_dir="${1:-/dev/null}"
  bench_kill_stale
  BENCH_SHARD_PIDS=()
  BENCH_ADDRS=()
  local i port addr
  local replicas="${SHARD_REPLICAS:-1}"
  if [[ "${MODE:-direct}" == "sequencer" ]]; then
    replicas="${SHARD_REPLICAS:-3}"
  fi
  for ((i = 0; i < SHARDS; i++)); do
    local r
    for ((r = 0; r < replicas; r++)); do
      port=$((BASE_PORT + i * replicas + r))
      addr="127.0.0.1:${port}"
      BENCH_ADDRS+=("$addr")
    done
  done
  BENCH_ADDRS_CSV=$(IFS=,; echo "${BENCH_ADDRS[*]}")
  local mode="${MODE:-direct}"
  local delay="${INJECT_DELAY:-0}"
  local naddr=${#BENCH_ADDRS[@]}
  for ((i = 0; i < naddr; i++)); do
    addr="${BENCH_ADDRS[$i]}"
    local shard=$((i / replicas))
    local replica=$((i % replicas))
    local -a extra=()
    if (( i == 0 )) && declare -p SHARD_0_EXTRA_ARGS &>/dev/null; then
      extra=("${SHARD_0_EXTRA_ARGS[@]}")
    fi
    if [[ -n "${SHARD_PPROF:-}" && "$i" == "0" ]]; then
      extra+=(-pprof "$SHARD_PPROF")
    fi
    local -a mode_args=(-mode "$mode" -inject-delay "$delay" -fsync "${FSYNC:-on}" -fsync-sim-latency "${FSYNC_SIM_LATENCY:-1ms}" -group-commit-max-delay "${GROUP_COMMIT_MAX_DELAY:-0}")
    if [[ "$mode" == "2pc" ]]; then
      local coord_csv="" ci
      for ((ci = 0; ci < ${COORDINATORS:-2}; ci++)); do
        if [[ -n "$coord_csv" ]]; then coord_csv+=","; fi
        coord_csv+="127.0.0.1:$(( ${COORD_BASE_PORT:-50071} + ci ))"
      done
      mode_args+=(-twopc-log "${log_dir}/shard-${i}.2pc.log" -twopc-escrow "${TWOPC_ESCROW:-off}" -coordinator-addrs "$coord_csv" -hold-stats "${log_dir}/shard-${i}.holds.json")
    fi
    if [[ "$mode" == "sequencer" ]]; then
      local seq_base="${SEQUENCER_PORT:-50081}"
      mode_args+=(-shard-addrs "$BENCH_ADDRS_CSV" -dedupe-epochs "${DEDUPE_EPOCHS:-20000}" -dedupe-window "${DEDUPE_WINDOW:-20s}" -wait-mode "${WAIT_MODE:-account}" -shard-replicas "$replicas" -replica-id "$replica" -sequencer-addrs "127.0.0.1:${seq_base},127.0.0.1:$((seq_base + 1)),127.0.0.1:$((seq_base + 2))")
      if [[ "${WAIT_STATS:-off}" == "on" ]]; then
        mode_args+=(-wait-stats)
      fi
    fi
    if [[ "$mode" == "sequencer" || "$mode" == "2pc" ]]; then
      # Hot balances are the same in every escrow mode, "off" included, and
      # in 2PC, so modes are compared on the same money.
      if [[ -n "${HOT_BALANCES:-}" ]]; then
        mode_args+=(-hot-balances "$HOT_BALANCES" -hot-placement "${HOT_PLACEMENT:-hashed}" -seed "${SEED:-1}")
      fi
    fi
    if [[ "$mode" == "sequencer" ]]; then
      # Only escrow "on" asks for rebalances; the shards ask, the sequencer
      # decides and logs.
      if [[ "${ESCROW:-off}" == "on" ]]; then
        mode_args+=(-rebalance-threshold "${REBALANCE_THRESHOLD:-0.25}")
      fi
    fi
    if [[ ${#extra[@]} -gt 0 ]]; then
      "$ROOT/bin/shard" \
        -shard-id "$shard" \
        -num-shards "$SHARDS" \
        -accounts-per-shard "${ACCOUNTS_PER_SHARD:-1000}" \
        -starting-balance "${STARTING_BALANCE:-10000000}" \
        -addr "$addr" \
        "${mode_args[@]}" \
        "${extra[@]}" \
        >"${log_dir}/shard-${i}.log" 2>&1 &
    else
      "$ROOT/bin/shard" \
        -shard-id "$shard" \
        -num-shards "$SHARDS" \
        -accounts-per-shard "${ACCOUNTS_PER_SHARD:-1000}" \
        -starting-balance "${STARTING_BALANCE:-10000000}" \
        -addr "$addr" \
        "${mode_args[@]}" \
        >"${log_dir}/shard-${i}.log" 2>&1 &
    fi
    BENCH_SHARD_PIDS+=("$!")
  done
  if ! "$ROOT/bin/wait-shards" \
    -addrs "$BENCH_ADDRS_CSV" \
    -num-shards "$SHARDS" \
    -accounts-per-shard "${ACCOUNTS_PER_SHARD:-1000}" \
    -timeout "${WAIT_SHARDS_TIMEOUT:-45s}"; then
    echo "bench: shard health check failed (Balance probe)" >&2
    exit 1
  fi
}

bench_start_sequencer() {
  local log_dir="$1"
  local log_path="$2"
  local base="${SEQUENCER_PORT:-50081}"
  local peers="1=127.0.0.1:${base},2=127.0.0.1:$((base + 1)),3=127.0.0.1:$((base + 2))"
  local i id addr
  BENCH_SEQUENCER_ADDR=""
  for ((i = 0; i < 3; i++)); do
    id=$((i + 1))
    addr="127.0.0.1:$((base + i))"
    "$ROOT/bin/sequencer" \
      -addr "$addr" \
      -id "$id" \
      -peers "$peers" \
      -raft-log "${log_dir}/sequencer-${id}.raft.log" \
      -shard-addrs "$BENCH_ADDRS_CSV" \
      -num-shards "$SHARDS" \
      -shard-replicas "${SHARD_REPLICAS:-3}" \
      -epoch-ms "${EPOCH_MS:-5}" \
      -epoch-max "${EPOCH_MAX:-4096}" \
      -log "${log_path}.${id}" \
      -inject-delay "${INJECT_DELAY:-0}" \
      -escrow "${ESCROW:-off}" \
      -hot-accounts "${HOT_ACCOUNTS:-0}" \
      -accounts-per-shard "${ACCOUNTS_PER_SHARD:-1000}" \
      -hot-placement "${HOT_PLACEMENT:-hashed}" \
      -seed "${SEED:-1}" \
      -escrow-slices "${ESCROW_SLICES:-0}" \
      -rebalance-every-epochs "${REBALANCE_EVERY_EPOCHS:-200}" \
      -drop-reply-pct "${DROP_REPLY_PCT:-0}" \
      -fsync "${FSYNC:-on}" \
      -fsync-sim-latency "${FSYNC_SIM_LATENCY:-1ms}" \
      -group-commit-max-delay "${GROUP_COMMIT_MAX_DELAY:-0}" \
      >"${log_dir}/sequencer-${id}.log" 2>&1 &
    BENCH_EXTRA_PIDS+=("$!")
    seq_pid="${BENCH_EXTRA_PIDS[$(( ${#BENCH_EXTRA_PIDS[@]} - 1 ))]}"
    if ! bench_wait_tcp "$addr" || ! kill -0 "$seq_pid" 2>/dev/null; then
      echo "bench: sequencer $id health check failed" >&2
      cat "${log_dir}/sequencer-${id}.log" >&2 || true
      exit 1
    fi
    if [[ -n "$BENCH_SEQUENCER_ADDR" ]]; then
      BENCH_SEQUENCER_ADDR+=","
    fi
    BENCH_SEQUENCER_ADDR+="$addr"
  done
  # Election timeout is 1s. Loadgen with retries off fails every payment
  # until a leader exists, so wait before the measured window starts.
  bench_wait_leader
}

# bench_wait_leader blocks until a sequencer reports a leader address.
bench_wait_leader() {
  local i leader
  if [[ ! -x "$ROOT/bin/leaderaddr" ]]; then
    go build -o "$ROOT/bin/leaderaddr" ./cmd/leaderaddr
  fi
  for ((i = 0; i < 50; i++)); do
    leader="$("$ROOT/bin/leaderaddr" -addrs "$BENCH_SEQUENCER_ADDR" 2>/dev/null || true)"
    if [[ -n "$leader" ]]; then
      echo "bench: leader $leader"
      return 0
    fi
    sleep 0.1
  done
  echo "bench: no raft leader within 5s" >&2
  return 1
}

# bench_collect_epoch_log copies the longest replica epoch log to the checker path.
bench_collect_epoch_log() {
  local log_path="$1"
  local best="" bestn=0 n i
  for ((i = 1; i <= 3; i++)); do
    if [[ -f "${log_path}.${i}" ]]; then
      n=$(wc -c < "${log_path}.${i}" | tr -d ' ')
      if (( n > bestn )); then
        bestn=$n
        best="${log_path}.${i}"
      fi
    fi
  done
  if [[ -n "$best" ]]; then
    cp "$best" "$log_path"
  fi
}

# Prints a process's total CPU time in seconds. ps reports [[d-]hh:]mm:ss(.ss).
bench_cpu_seconds() {
  ps -o cputime= -p "$1" 2>/dev/null | awk 'NF { n = split($1, a, ":"); s = 0; for (i = 1; i <= n; i++) s = s * 60 + a[i]; printf "%.2f", s }'
}

# Prints "shard0=12.3,shard1=...,sequencer=..." (or coordinator0=...) for the running processes.
# Call before bench_stop_extras.
bench_cpu_csv() {
  local out="" i v
  for ((i = 0; i < ${#BENCH_SHARD_PIDS[@]}; i++)); do
    v="$(bench_cpu_seconds "${BENCH_SHARD_PIDS[$i]}")"
    [[ -n "$v" ]] && out+="shard${i}=${v},"
  done
  if [[ "${MODE:-direct}" == "sequencer" && ${#BENCH_EXTRA_PIDS[@]} -gt 0 ]]; then
    for ((i = 0; i < ${#BENCH_EXTRA_PIDS[@]}; i++)); do
      v="$(bench_cpu_seconds "${BENCH_EXTRA_PIDS[$i]}")"
      [[ -n "$v" ]] && out+="sequencer$((i + 1))=${v},"
    done
  elif [[ "${MODE:-direct}" == "2pc" ]]; then
    for ((i = 0; i < ${#BENCH_EXTRA_PIDS[@]}; i++)); do
      v="$(bench_cpu_seconds "${BENCH_EXTRA_PIDS[$i]}")"
      [[ -n "$v" ]] && out+="coordinator${i}=${v},"
    done
  fi
  echo "${out%,}"
}

# Restarts one coordinator on the same address and decision log.
bench_restart_coordinator() {
  local log_dir="$1" i="$2"
  local base="${COORD_BASE_PORT:-50071}"
  local addr="127.0.0.1:$((base + i))"
  "$ROOT/bin/coordinator" \
    -addr "$addr" \
    -id "c${i}" \
    -shard-addrs "$BENCH_ADDRS_CSV" \
    -inject-delay "${INJECT_DELAY:-0}" \
    -twopc-prepare "${TWOPC_PREPARE:-sequential}" \
    -twopc-policy "${TWOPC_POLICY:-wait-sorted}" \
    -decision-log "${log_dir}/coordinator-${i}.decision.log" \
    -fsync "${FSYNC:-on}" \
    -fsync-sim-latency "${FSYNC_SIM_LATENCY:-1ms}" \
    -group-commit-max-delay "${GROUP_COMMIT_MAX_DELAY:-0}" \
    >>"${log_dir}/coordinator-${i}.log" 2>&1 &
  BENCH_EXTRA_PIDS[$i]="$!"
  # Recover may resend unacked commits before the process listens.
  if ! bench_wait_tcp "$addr" 400; then
    echo "bench: restarted coordinator $addr did not listen" >&2
    return 1
  fi
}

# Restarts one sequencer replica on the same Raft log.
bench_restart_sequencer() {
  local log_dir="$1" log_path="$2" i="$3"
  local base="${SEQUENCER_PORT:-50081}"
  local peers="1=127.0.0.1:${base},2=127.0.0.1:$((base + 1)),3=127.0.0.1:$((base + 2))"
  local id=$((i + 1))
  local addr="127.0.0.1:$((base + i))"
  "$ROOT/bin/sequencer" \
    -addr "$addr" \
    -id "$id" \
    -peers "$peers" \
    -raft-log "${log_dir}/sequencer-${id}.raft.log" \
    -shard-addrs "$BENCH_ADDRS_CSV" \
    -num-shards "$SHARDS" \
    -shard-replicas "${SHARD_REPLICAS:-3}" \
    -epoch-ms "${EPOCH_MS:-5}" \
    -epoch-max "${EPOCH_MAX:-4096}" \
    -log "${log_path}.${id}" \
    -inject-delay "${INJECT_DELAY:-0}" \
    -escrow "${ESCROW:-off}" \
    -hot-accounts "${HOT_ACCOUNTS:-0}" \
    -accounts-per-shard "${ACCOUNTS_PER_SHARD:-1000}" \
    -hot-placement "${HOT_PLACEMENT:-hashed}" \
    -seed "${SEED:-1}" \
    -escrow-slices "${ESCROW_SLICES:-0}" \
    -rebalance-every-epochs "${REBALANCE_EVERY_EPOCHS:-200}" \
    -drop-reply-pct "${DROP_REPLY_PCT:-0}" \
    -fsync "${FSYNC:-on}" \
    -fsync-sim-latency "${FSYNC_SIM_LATENCY:-1ms}" \
    -group-commit-max-delay "${GROUP_COMMIT_MAX_DELAY:-0}" \
    >>"${log_dir}/sequencer-${id}.log" 2>&1 &
  BENCH_EXTRA_PIDS[$i]="$!"
  bench_wait_tcp "$addr"
}

# Restarts one shard replica with --catch-up.
bench_restart_shard_replica() {
  local log_dir="$1" idx="$2"
  local replicas="${SHARD_REPLICAS:-3}"
  local addr="${BENCH_ADDRS[$idx]}"
  local shard=$((idx / replicas))
  local replica=$((idx % replicas))
  local seq_base="${SEQUENCER_PORT:-50081}"
  local -a mode_args=(-mode sequencer -inject-delay "${INJECT_DELAY:-0}" -fsync "${FSYNC:-on}" -fsync-sim-latency "${FSYNC_SIM_LATENCY:-1ms}" -group-commit-max-delay "${GROUP_COMMIT_MAX_DELAY:-0}")
  mode_args+=(-shard-addrs "$BENCH_ADDRS_CSV" -dedupe-epochs "${DEDUPE_EPOCHS:-20000}" -dedupe-window "${DEDUPE_WINDOW:-20s}" -wait-mode "${WAIT_MODE:-account}" -shard-replicas "$replicas" -replica-id "$replica" -sequencer-addrs "127.0.0.1:${seq_base},127.0.0.1:$((seq_base + 1)),127.0.0.1:$((seq_base + 2))" -catch-up)
  if [[ -n "${HOT_BALANCES:-}" ]]; then
    mode_args+=(-hot-balances "$HOT_BALANCES" -hot-placement "${HOT_PLACEMENT:-hashed}" -seed "${SEED:-1}")
  fi
  if [[ "${ESCROW:-off}" == "on" ]]; then
    mode_args+=(-rebalance-threshold "${REBALANCE_THRESHOLD:-0.25}")
  fi
  "$ROOT/bin/shard" \
    -shard-id "$shard" \
    -num-shards "$SHARDS" \
    -accounts-per-shard "${ACCOUNTS_PER_SHARD:-1000}" \
    -starting-balance "${STARTING_BALANCE:-10000000}" \
    -addr "$addr" \
    "${mode_args[@]}" \
    >>"${log_dir}/shard-${idx}.log" 2>&1 &
  BENCH_SHARD_PIDS[$idx]="$!"
  bench_wait_tcp "$addr"
}

bench_pid_on_port() {
  lsof -nP -tiTCP:"${1##*:}" -sTCP:LISTEN 2>/dev/null | head -n 1
}

bench_start_coordinators() {
  local log_dir="$1"
  local n="${COORDINATORS:-2}"
  local base="${COORD_BASE_PORT:-50071}"
  BENCH_COORD_ADDRS=()
  local i port addr
  for ((i = 0; i < n; i++)); do
    port=$((base + i))
    addr="127.0.0.1:${port}"
    BENCH_COORD_ADDRS+=("$addr")
    local -a coord_extra=()
    if [[ "$i" == "0" && -n "${COORD_PPROF:-}" ]]; then
      coord_extra=(-pprof "$COORD_PPROF")
    fi
    "$ROOT/bin/coordinator" \
      -addr "$addr" \
      -id "c${i}" \
      -shard-addrs "$BENCH_ADDRS_CSV" \
      -inject-delay "${INJECT_DELAY:-0}" \
      -twopc-prepare "${TWOPC_PREPARE:-sequential}" \
      -twopc-policy "${TWOPC_POLICY:-wait-sorted}" \
      -decision-log "${log_dir}/coordinator-${i}.decision.log" \
      -fsync "${FSYNC:-on}" \
      -fsync-sim-latency "${FSYNC_SIM_LATENCY:-1ms}" \
      -group-commit-max-delay "${GROUP_COMMIT_MAX_DELAY:-0}" \
      ${coord_extra[@]+"${coord_extra[@]}"} \
      >"${log_dir}/coordinator-${i}.log" 2>&1 &
    BENCH_EXTRA_PIDS+=("$!")
  done
  BENCH_COORD_CSV=$(IFS=,; echo "${BENCH_COORD_ADDRS[*]}")
  for addr in "${BENCH_COORD_ADDRS[@]}"; do
    if ! bench_wait_tcp "$addr"; then
      echo "bench: coordinator health check failed for $addr" >&2
      exit 1
    fi
  done
}
