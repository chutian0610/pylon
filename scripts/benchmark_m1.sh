#!/usr/bin/env bash
set -euo pipefail

RUNS="${PYLON_BENCHMARK_RUNS:-5}"
WARMUP_RUNS="${PYLON_BENCHMARK_WARMUP:-1}"
OUTPUT=""

while [[ $# -gt 0 ]]; do
  case "$1" in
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
      echo "usage: $0 [--runs N] [--warmup N] [--output FILE]" >&2
      exit 2
      ;;
  esac
done

if [[ ! -x ./target/debug/pylon ]]; then
  echo "./target/debug/pylon not found; run cargo build -p pylon first" >&2
  exit 1
fi

if [[ -f .env ]]; then
  set -a
  source .env
  set +a
fi
export PYLON_MINIO_PASSWORD="${PYLON_MINIO_PASSWORD:?set PYLON_MINIO_PASSWORD}"
export PYLON_ICEBERG_REST_URI="${PYLON_ICEBERG_REST_URI:-http://localhost:8181/catalog}"
export PYLON_ICEBERG_REST_WAREHOUSE="${PYLON_ICEBERG_REST_WAREHOUSE:-pylon}"
export PYLON_ICEBERG_S3_ENDPOINT="${PYLON_ICEBERG_S3_ENDPOINT:-http://127.0.0.1:9000}"
export PYLON_ICEBERG_S3_ACCESS_KEY_ID="${PYLON_ICEBERG_S3_ACCESS_KEY_ID:-pylon}"
export PYLON_ICEBERG_S3_SECRET_ACCESS_KEY="${PYLON_ICEBERG_S3_SECRET_ACCESS_KEY:-$PYLON_MINIO_PASSWORD}"
export PYLON_ICEBERG_S3_REGION="${PYLON_ICEBERG_S3_REGION:-us-east-1}"

SCALE_FACTOR="${PYLON_TPCH_SCALE_FACTOR:-1}"
QUERIES=(
  "q1|SELECT l_returnflag, l_linestatus, SUM(l_quantity), SUM(l_extendedprice), SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)), AVG(l_quantity), COUNT(*) FROM lineitem WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus"
  "q6|SELECT SUM(l_extendedprice * l_discount) FROM lineitem WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' AND l_discount BETWEEN 0.04 AND 0.06 AND l_quantity < 24.00"
)

result_file="$(mktemp)"
trap 'rm -f "$result_file"' EXIT
: > "$result_file"

for entry in "${QUERIES[@]}"; do
  name="${entry%%|*}"
  sql="${entry#*|}"
  for _ in $(seq 1 "$WARMUP_RUNS"); do
    ./target/debug/pylon "$sql" >/dev/null
  done
  for _ in $(seq 1 "$RUNS"); do
    start="$(python3 -c 'import time; print(time.perf_counter_ns())')"
    ./target/debug/pylon "$sql" >/dev/null
    end="$(python3 -c 'import time; print(time.perf_counter_ns())')"
    python3 - "$name" "$start" "$end" >> "$result_file" <<'PY'
import sys
name, start, end = sys.argv[1:]
print(f"{name}\t{(int(end) - int(start)) / 1_000_000:.3f}")
PY
  done
done

metrics="$(python3 - "$SCALE_FACTOR" "$RUNS" "$WARMUP_RUNS" "$result_file" <<'PY'
import collections
import datetime as dt
import platform
import statistics
import subprocess
import sys

scale, runs, warmup, path = sys.argv[1:]
samples = collections.defaultdict(list)
with open(path, encoding="utf-8") as file:
    for line in file:
        name, milliseconds = line.rstrip().split("\t")
        samples[name].append(float(milliseconds))

def version(command):
    try:
        return subprocess.check_output(command, text=True).strip().splitlines()[0]
    except (OSError, subprocess.CalledProcessError):
        return "unknown"

print("## M1 latency baseline (reference, no target)")
print()
print(f"- Generated: {dt.datetime.now(dt.UTC).isoformat(timespec='seconds').replace('+00:00', 'Z')}")
print(f"- Scale factor: {scale}")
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
print("| Query | Mean (ms) | Median (ms) | Min (ms) | Max (ms) | Samples |")
print("|---|---:|---:|---:|---:|---:|")
for name in sorted(samples):
    values = samples[name]
    mean = statistics.fmean(values)
    median = statistics.median(values)
    print(f"| {name.upper()} | {mean:.3f} | {median:.3f} | {min(values):.3f} | {max(values):.3f} | {len(values)} |")
PY
)"

if [[ -n "$OUTPUT" ]]; then
  mkdir -p "$(dirname "$OUTPUT")"
  printf '%s\n' "$metrics" > "$OUTPUT"
  printf '%s\n' "$metrics"
else
  printf '%s\n' "$metrics"
fi
