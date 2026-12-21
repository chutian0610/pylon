#!/usr/bin/env bash
set -euo pipefail

SCALE_FACTOR="${PYLON_TPCH_SCALE_FACTOR:-1}"
WORKERS="${PYLON_M3_WORKERS:-2}"
RUNS="${PYLON_BENCHMARK_RUNS:-1}"
OUTPUT=""
KEEP_DATA="${PYLON_M3_KEEP_DATA:-0}"
ARTIFACT_DIR=""
LOG_DIR_ARG=""
DATA_DIR_ARG=""
QUERY_NUMBERS=()
benchmark_file=""
PRINT_QUERY_SELECTION=0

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
    --output)
      OUTPUT="$2"
      shift 2
      ;;
    --artifact-dir)
      ARTIFACT_DIR="$2"
      shift 2
      ;;
    --log-dir)
      LOG_DIR_ARG="$2"
      shift 2
      ;;
    --data-dir)
      DATA_DIR_ARG="$2"
      shift 2
      ;;
    --print-query-selection)
      PRINT_QUERY_SELECTION=1
      shift
      ;;
    --query)
      if [[ $# -lt 2 ]]; then
        echo "--query requires at least one query number" >&2
        exit 2
      fi
      query_spec="$2"
      shift 2
      while [[ -n "$query_spec" ]]; do
        value="${query_spec%%,*}"
        QUERY_NUMBERS+=("$value")
        if [[ "$query_spec" == *","* ]]; then
          query_spec="${query_spec#*,}"
        else
          query_spec=""
        fi
      done
      while [[ $# -gt 0 && "$1" =~ ^[0-9]+$ ]]; do
        QUERY_NUMBERS+=("$1")
        shift
      done
      if [[ -z "${QUERY_NUMBERS[*]:-}" ]]; then
        echo "--query requires at least one query number" >&2
        exit 2
      fi
      ;;
    *)
      echo "usage: $0 [--workers N] [--runs N] [--output FILE] [--artifact-dir DIR] [--log-dir DIR] [--data-dir DIR] [--query N [N ...]] [--print-query-selection]" >&2
      exit 2
      ;;
  esac
done

if [[ "${#QUERY_NUMBERS[@]}" -gt 0 ]]; then
  for number in "${QUERY_NUMBERS[@]}"; do
    if [[ -z "$number" ]]; then
      echo "--query contains an empty query number" >&2
      exit 2
    fi
    if [[ "$number" -lt 1 || "$number" -gt 22 ]]; then
      echo "query number must be between 1 and 22: $number" >&2
      exit 2
    fi
  done
fi
if [[ "${#QUERY_NUMBERS[@]}" -gt 0 && -n "$OUTPUT" ]]; then
  echo "--output is only supported by full Q1-Q22 runs" >&2
  exit 2
fi

if [[ "$WORKERS" -lt 1 ]]; then
  echo "workers must be at least 1" >&2
  exit 2
fi
if [[ "$RUNS" -lt 1 ]]; then
  echo "runs must be at least 1" >&2
  exit 2
fi
if [[ "$PRINT_QUERY_SELECTION" == 1 ]]; then
  if [[ "${#QUERY_NUMBERS[@]}" -eq 0 ]]; then
    mapfile -t QUERY_NUMBERS < <(seq 1 22)
  fi
  printf '%s\n' "${QUERY_NUMBERS[@]}"
  exit 0
fi
has_tpch_data() {
  local table
  for table in customer lineitem nation orders partsupp part region supplier; do
    if ! compgen -G "$1/$table/*.parquet" >/dev/null; then
      return 1
    fi
  done
}

validate_reused_scale_factor() {
  local metadata="$1/.pylon-m3-acceptance.json"
  if [[ ! -f "$metadata" ]]; then
    return 0
  fi
  if ! PYTHONPATH=scripts .venv/bin/python - "$SCALE_FACTOR" "$metadata" <<'PY'
import json
import pathlib
import sys

scale_factor, metadata_path = sys.argv[1:]
metadata = json.loads(pathlib.Path(metadata_path).read_text(encoding="utf-8"))
if float(metadata["scale_factor"]) != float(scale_factor):
    raise SystemExit(
        f"data dir scale factor is {metadata['scale_factor']}, expected {scale_factor}"
    )
PY
  then
    return 1
  fi
}

if [[ -n "$DATA_DIR_ARG" ]]; then
  DATA_DIR="$DATA_DIR_ARG"
  DATA_DIR_IS_TEMP=0
  mkdir -p "$DATA_DIR"
  DATA_DIR="$(cd "$DATA_DIR" && pwd)"
else
  DATA_DIR="$(mktemp -d /tmp/pylon-m3-acceptance.XXXXXX)"
  DATA_DIR_IS_TEMP=1
fi
if [[ -n "$LOG_DIR_ARG" ]]; then
  LOG_DIR="$LOG_DIR_ARG"
  LOG_DIR_IS_TEMP=0
elif [[ -n "$ARTIFACT_DIR" ]]; then
  LOG_DIR="$ARTIFACT_DIR"
  LOG_DIR_IS_TEMP=0
else
  LOG_DIR="${DATA_DIR}-failure-logs"
  LOG_DIR_IS_TEMP=1
fi
mkdir -p "$LOG_DIR"

cleanup() {
  status=$?
  for pid in "${PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  if [[ -n "$benchmark_file" ]]; then
    rm -f "$benchmark_file"
  fi
  if [[ "$DATA_DIR_IS_TEMP" == 1 && "$KEEP_DATA" != "1" && "$status" == 0 ]]; then
    rm -rf "$DATA_DIR"
  fi
  if [[ "$LOG_DIR_IS_TEMP" == 1 && "$status" == 0 ]]; then
    rm -rf "$LOG_DIR"
  fi
}
trap cleanup EXIT

./scripts/cargo.sh build -p pylon -p pylon-worker
if [[ "${#QUERY_NUMBERS[@]}" -eq 0 ]]; then
  ./scripts/cargo.sh test -p pylon-distributed --test distributed_join \
    join_exchange_memory_limit_returns_user_visible_error -- --exact
fi

benchmark_file="$(mktemp)"
PIDS=()

if ! has_tpch_data "$DATA_DIR"; then
  PYTHONPATH=scripts .venv/bin/python scripts/generate_tpch.py \
    --scale-factor "$SCALE_FACTOR" \
    --parquet-output "$DATA_DIR" \
    --files "$((WORKERS * 2))"
  cat > "$DATA_DIR/.pylon-m3-acceptance.json" <<JSON
{"scale_factor": "$SCALE_FACTOR", "workers": "$WORKERS"}
JSON
else
  if ! validate_reused_scale_factor "$DATA_DIR"; then
    exit 2
  fi
  echo "Reusing M3 Parquet data: $DATA_DIR"
fi

PORT_START="${PYLON_M3_PORT_START:-$((RANDOM % 20000 + 20000))}"
WORKER_ENDPOINTS=()
for index in $(seq 0 "$((WORKERS - 1))"); do
  endpoint="127.0.0.1:$((PORT_START + index))"
  (
    exec > "$LOG_DIR/worker-$index.log" 2>&1
    exec ./target/debug/pylon-worker --bind "$endpoint" --data-dir "$DATA_DIR"
  ) &
  PIDS+=("$!")
  WORKER_ENDPOINTS+=("$endpoint")
done

PYLON_WORKERS="$(IFS=,; echo "${WORKER_ENDPOINTS[*]}")"
export PYLON_WORKERS
export PYLON_DATA_DIR="$DATA_DIR"
QUERY_SPEC="$(IFS=,; echo "${QUERY_NUMBERS[*]:-}")"
for _ in $(seq 1 30); do
  if ./target/debug/pylon --check-workers >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
./target/debug/pylon --check-workers >/dev/null

: > "$benchmark_file"

acceptance_failed=0
if ! PYTHONPATH=scripts .venv/bin/python scripts/m3_acceptance.py \
  --data-dir "$DATA_DIR" \
  --log-dir "$LOG_DIR" \
  --runs "$RUNS" \
  --queries "$QUERY_SPEC" \
  --benchmark-output "$benchmark_file"; then
  acceptance_failed=1
fi

if [[ "$acceptance_failed" == 1 ]]; then
  echo "M3 acceptance failed. Preserved data: $DATA_DIR" >&2
  echo "M3 acceptance failed. Preserved failure logs: $LOG_DIR" >&2
  exit 1
fi

if [[ "${#QUERY_NUMBERS[@]}" -gt 0 ]]; then
  printf '\nM3 subset acceptance complete (%s worker, SF %s, queries: %s).\n' \
    "$WORKERS" "$SCALE_FACTOR" "$QUERY_SPEC"
  exit 0
fi

PYTHONPATH=scripts .venv/bin/python - "$SCALE_FACTOR" "$WORKERS" "$RUNS" "$benchmark_file" "$OUTPUT" <<'PY'
import datetime as dt
import pathlib
import platform
import statistics
import subprocess
import sys

import duckdb
from tpch_queries import QUERIES

scale, workers, runs, benchmark_path, output_path = sys.argv[1:]
samples: dict[tuple[str, int], list[float]] = {}
for line in pathlib.Path(benchmark_path).read_text(encoding="utf-8").splitlines():
    topology, number, elapsed = line.split("\t")
    samples.setdefault((topology, int(number)), []).append(float(elapsed))


def version(command: list[str]) -> str:
    try:
        return subprocess.check_output(command, text=True).strip().splitlines()[0]
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


cpu_label = (
    subprocess.check_output(
        ["sysctl", "-n", "machdep.cpu.brand_string"], text=True
    ).strip()
    if platform.system() == "Darwin"
    else platform.processor() or platform.machine()
)
lines = [
    "## M3 distributed TPC-H baseline (reference, no target)",
    "",
    f"- Generated: {dt.datetime.now(dt.UTC).isoformat(timespec='seconds').replace('+00:00', 'Z')}",
    f"- Scale factor: {scale}",
    f"- Workers: {workers}",
    f"- Builds: debug; runs per query: {runs}",
    f"- Host: {platform.platform()}",
    f"- CPU: {cpu_label}",
    f"- Rust: {version(['rustc', '--version'])}",
    f"- DuckDB: {duckdb.__version__}",
    "- Checks: Q1-Q22 local vs distributed vs DuckDB semantic row match; "
    "NULL semantics via Q13/Q22; exact join-type and unreachable-worker messages; "
    "exchange memory limit is covered by a workspace test",
    "- Acceptance result: Q1-Q22 PASS; worker-unreachable PASS; join-type-error PASS",
    "",
    "| Topology | Query | Description | Mean (ms) | Median (ms) | Min (ms) | Max (ms) | Samples |",
    "|---|---|---|---:|---:|---:|---:|---:|",
]
for topology in ("local", "distributed"):
    topology_label = topology if topology == "local" else f"{workers}W"
    for number in range(1, 23):
        values = samples[(topology, number)]
        lines.append(
            f"| {topology_label} | Q{number} | {QUERIES[number].description} | "
            f"{statistics.fmean(values):.3f} | {statistics.median(values):.3f} | "
            f"{min(values):.3f} | {max(values):.3f} | {len(values)} |"
        )
report = "\n".join(lines) + "\n"
if output_path:
    destination = pathlib.Path(output_path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(report, encoding="utf-8")
print(report, end="")
PY

printf '\nM3 acceptance complete (%s worker, SF %s).\n' "$WORKERS" "$SCALE_FACTOR"
