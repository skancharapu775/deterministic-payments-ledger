#!/usr/bin/env bash
# Measure real p50/p99 latency of one isolated log file fsync on this host.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
go run ./bench/cmd/measurelogfsync/ -samples "${SAMPLES:-400}" -path "${TMPDIR:-/tmp}/ledger-fsync-sample.bin"