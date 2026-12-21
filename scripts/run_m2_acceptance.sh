#!/usr/bin/env bash
set -euo pipefail

SCALE_FACTOR="${PYLON_TPCH_SCALE_FACTOR:-0.0001}"
WORKERS="${PYLON_M2_WORKERS:-2}"
RUNS="${PYLON_BENCHMARK_RUNS:-3}"
WARMUP_RUNS="${PYLON_BENCHMARK_WARMUP:-1}"
OUTPUT=""
KEEP_DATA="${PYLON_M2_KEEP_DATA:-0}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --workers)
      WORKERS="$2"
      shift 2
      ;;
    --runs)
      RUNS="$2"
      shift 2
      ;;
    --warmup)
      WARMUP_RUNS="$2"
      shift 2
      ;;
    --output)
      OUTPUT="$2"
      shift 2
      ;;
    *)
      echo "usage: $0 [--workers 1|2] [--runs N] [--warmup N] [--output FILE]" >&2
      exit 2
      ;;
  esac
done

if [[ "$WORKERS" != "1" && "$WORKERS" != "2" ]]; then
  echo "workers must be 1 or 2" >&2
  exit 1
fi

./scripts/check_env.sh
./scripts/cargo.sh build -p pylon -p pylon-worker

DATA_DIR="$(mktemp -d /tmp/pylon-m2-acceptance.XXXXXX)"
PIDS=()
cleanup() {
  for pid in "${PIDS[@]}"; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  if [[ "$KEEP_DATA" != "1" ]]; then
    rm -rf "$DATA_DIR"
  fi
}
trap cleanup EXIT

.venv/bin/python scripts/generate_sf1_parquet.py \
  --output "$DATA_DIR" \
  --scale-factor "$SCALE_FACTOR" \
  --files "$((WORKERS * 2))"

PORT_START="${PYLON_M2_PORT_START:-$((RANDOM % 20000 + 20000))}"
WORKER_ENDPOINTS=()
for index in $(seq 0 "$((WORKERS - 1))"); do
  port=$((PORT_START + index))
  endpoint="127.0.0.1:${port}"
  ./target/debug/pylon-worker --bind "$endpoint" --data-dir "$DATA_DIR" &
  PIDS+=($!)
  WORKER_ENDPOINTS+=("$endpoint")
done

for _ in $(seq 1 30); do
  if PYLON_WORKERS="$(IFS=,; echo "${WORKER_ENDPOINTS[*]}")" \
    ./target/debug/pylon --check-workers >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

SQL="SELECT l_returnflag, l_linestatus, COUNT(*), SUM(l_quantity), AVG(l_quantity) \
FROM lineitem GROUP BY l_returnflag, l_linestatus"
LOCAL_OUTPUT="$DATA_DIR/local.txt"
DISTRIBUTED_OUTPUT="$DATA_DIR/distributed.txt"

./target/debug/pylon --data-dir "$DATA_DIR" "$SQL" > "$LOCAL_OUTPUT"
PYLON_WORKERS="$(IFS=,; echo "${WORKER_ENDPOINTS[*]}")"
export PYLON_WORKERS
./target/debug/pylon --remote --data-dir "$DATA_DIR" "$SQL" > "$DISTRIBUTED_OUTPUT"

python3 - "$LOCAL_OUTPUT" "$DISTRIBUTED_OUTPUT" <<'PY'
import pathlib
import sys

def cells(path):
    rows = []
    for line in pathlib.Path(path).read_text().splitlines()[2:]:
        parts = [cell.strip() for cell in line.split("|")]
        if len(parts) > 1 and parts[0]:
            rows.append(parts)
    return sorted(rows)

local = cells(sys.argv[1])
distributed = cells(sys.argv[2])
if len(local) != len(distributed):
    print(f"row count differs: local={len(local)} distributed={len(distributed)}")
    raise SystemExit(1)
for local_row, distributed_row in zip(local, distributed):
    for index, (local_cell, distributed_cell) in enumerate(zip(local_row, distributed_row)):
        try:
            local_number = float(local_cell.replace(",", ""))
            distributed_number = float(distributed_cell.replace(",", ""))
        except ValueError:
            if local_cell != distributed_cell:
                print(f"cell differs at column {index}: local={local_cell} distributed={distributed_cell}")
                raise SystemExit(1)
            continue
        if abs(local_number - distributed_number) > 1e-4:
            print(f"number differs at column {index}: local={local_number} distributed={distributed_number}")
            raise SystemExit(1)
print("local and distributed outputs agree")
PY

if command -v duckdb >/dev/null; then
  glob="$DATA_DIR/lineitem/*.parquet"
  duckdb -c "SELECT l_returnflag, l_linestatus, COUNT(*), SUM(l_quantity), AVG(l_quantity) \
FROM read_parquet('$glob') GROUP BY l_returnflag, l_linestatus" > "$DATA_DIR/duckdb.txt"
  python3 - "$DISTRIBUTED_OUTPUT" "$DATA_DIR/duckdb.txt" <<'PY'
import re
import sys

def cells(path):
    rows = []
    for line in pathlib.Path(path).read_text().splitlines()[2:]:
        parts = [cell.strip() for cell in line.split("|")]
        if len(parts) > 1 and parts[0]:
            rows.append(parts)
    return sorted(rows)

import pathlib

ours = cells(sys.argv[1])
theirs = cells(sys.argv[2])
if len(ours) != len(theirs):
    print(f"row count differs: pylon={len(ours)} duckdb={len(theirs)}")
    raise SystemExit(1)
for ours_row, theirs_row in zip(ours, theirs):
    for index, (ours_cell, theirs_cell) in enumerate(zip(ours_row, theirs_row)):
        try:
            ours_number = float(ours_cell.replace(",", ""))
            theirs_number = float(theirs_cell.replace(",", ""))
        except ValueError:
            if ours_cell != theirs_cell:
                print(f"cell differs at column {index}: pylon={ours_cell} duckdb={theirs_cell}")
                raise SystemExit(1)
            continue
        if abs(ours_number - theirs_number) > 1e-4:
            print(f"number differs at column {index}: pylon={ours_number} duckdb={theirs_number}")
            raise SystemExit(1)
print("distributed output agrees with DuckDB")
PY
else
  echo "duckdb not found; skipping oracle comparison"
fi

result_file="$(mktemp)"
trap 'rm -f "$result_file"' EXIT
: > "$result_file"
for _ in $(seq 1 "$WARMUP_RUNS"); do
  ./target/debug/pylon --remote --data-dir "$DATA_DIR" "$SQL" >/dev/null
done
for _ in $(seq 1 "$RUNS"); do
  start="$(python3 -c 'import time; print(time.perf_counter_ns())')"
  ./target/debug/pylon --remote --data-dir "$DATA_DIR" "$SQL" >/dev/null
  end="$(python3 -c 'import time; print(time.perf_counter_ns())')"
  python3 - "$start" "$end" >> "$result_file" <<'PY'
import sys
start, end = sys.argv[1:]
print(f"{(int(end) - int(start)) / 1_000_000:.3f}")
PY
done

metrics="$(python3 - "$SCALE_FACTOR" "$WORKERS" "$RUNS" "$WARMUP_RUNS" "$result_file" <<'PY'
import datetime as dt
import platform
import statistics
import subprocess
import sys

scale, workers, runs, warmup, path = sys.argv[1:]
values = [float(line) for line in open(path, encoding="utf-8") if line.strip()]

def version(command):
    try:
        return subprocess.check_output(command, text=True).strip().splitlines()[0]
    except (OSError, subprocess.CalledProcessError):
        return "unknown"

print("## M2 distributed latency baseline (reference, no target)")
print()
print(f"- Generated: {dt.datetime.now(dt.UTC).isoformat(timespec='seconds').replace('+00:00', 'Z')}")
print(f"- Scale factor: {scale}")
print(f"- Workers: {workers}")
print(f"- Builds: debug; runs: {runs}; warmups: {warmup}")
print(f"- Host: {platform.platform()}")
cpu_label = (
    subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip()
    if platform.system() == "Darwin"
    else platform.processor() or platform.machine()
)
print(f"- CPU: {cpu_label}")
print(f"- Rust: {version(['rustc', '--version'])}")
print()
mean = statistics.fmean(values)
median = statistics.median(values)
print("| Topology | Query | Mean (ms) | Median (ms) | Min (ms) | Max (ms) | Samples |")
print("|---|---|---:|---:|---:|---:|---:|")
print(f"| {workers}W | group-by | {mean:.3f} | {median:.3f} | {min(values):.3f} | {max(values):.3f} | {len(values)} |")
PY
)"

if [[ -n "$OUTPUT" ]]; then
  mkdir -p "$(dirname "$OUTPUT")"
  printf '%s\n' "$metrics" > "$OUTPUT"
  printf '%s\n' "$metrics"
else
  printf '%s\n' "$metrics"
fi

printf '\nM2 acceptance complete (%s worker).\n' "$WORKERS"
