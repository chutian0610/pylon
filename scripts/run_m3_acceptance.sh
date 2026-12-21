#!/usr/bin/env bash
set -euo pipefail

SCALE_FACTOR="${PYLON_TPCH_SCALE_FACTOR:-1}"
WORKERS="${PYLON_M3_WORKERS:-2}"
RUNS="${PYLON_BENCHMARK_RUNS:-1}"
OUTPUT=""
KEEP_DATA="${PYLON_M3_KEEP_DATA:-0}"
ARTIFACT_DIR=""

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
    *)
      echo "usage: $0 [--workers N] [--runs N] [--output FILE] [--artifact-dir DIR]" >&2
      exit 2
      ;;
  esac
done

if [[ "$WORKERS" -lt 1 ]]; then
  echo "workers must be at least 1" >&2
  exit 2
fi
if [[ "$RUNS" -lt 1 ]]; then
  echo "runs must be at least 1" >&2
  exit 2
fi
if [[ -n "$ARTIFACT_DIR" ]]; then
  mkdir -p "$ARTIFACT_DIR"
fi

./scripts/cargo.sh build -p pylon -p pylon-worker
./scripts/cargo.sh test -p pylon-distributed --test distributed_join \
  join_exchange_memory_limit_returns_user_visible_error -- --exact

DATA_DIR="$(mktemp -d /tmp/pylon-m3-acceptance.XXXXXX)"
result_file="$(mktemp)"
benchmark_file="$(mktemp)"
PIDS=()
cleanup() {
  for pid in "${PIDS[@]}"; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  rm -f "$result_file" "$benchmark_file"
  if [[ "$KEEP_DATA" != "1" ]]; then
    rm -rf "$DATA_DIR"
  fi
}
trap cleanup EXIT

PYTHONPATH=scripts .venv/bin/python scripts/generate_tpch.py \
  --scale-factor "$SCALE_FACTOR" \
  --parquet-output "$DATA_DIR" \
  --files "$((WORKERS * 2))"

PORT_START="${PYLON_M3_PORT_START:-$((RANDOM % 20000 + 20000))}"
WORKER_ENDPOINTS=()
for index in $(seq 0 "$((WORKERS - 1))"); do
  endpoint="127.0.0.1:$((PORT_START + index))"
  (
    if [[ -n "$ARTIFACT_DIR" ]]; then
      exec > "$ARTIFACT_DIR/worker-$index.log" 2>&1
    fi
    exec ./target/debug/pylon-worker --bind "$endpoint" --data-dir "$DATA_DIR"
  ) &
  PIDS+=("$!")
  WORKER_ENDPOINTS+=("$endpoint")
done

PYLON_WORKERS="$(IFS=,; echo "${WORKER_ENDPOINTS[*]}")"
export PYLON_WORKERS
export PYLON_DATA_DIR="$DATA_DIR"
for _ in $(seq 1 30); do
  if ./target/debug/pylon --check-workers >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
./target/debug/pylon --check-workers >/dev/null

: > "$result_file"
: > "$benchmark_file"

PYTHONPATH=scripts .venv/bin/python - "$result_file" "$benchmark_file" "$DATA_DIR" "$RUNS" <<'PY'
import os
import pathlib
import subprocess
import sys
import time

import duckdb
from duckdb_oracle import (
    compare_rows,
    normalize_engine_rows,
    normalized_rows,
    parse_pylon_rows,
)
from tpch_queries import QUERIES, TABLE_NAMES

result_path = pathlib.Path(sys.argv[1])
benchmark_path = pathlib.Path(sys.argv[2])
data_dir = pathlib.Path(sys.argv[3])
runs = int(sys.argv[4])
failed = []


def run_pylon(*arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["./target/debug/pylon", *arguments],
        text=True,
        capture_output=True,
        timeout=300,
    )


connection = duckdb.connect()
for table in TABLE_NAMES:
    glob = str(data_dir / table / "*.parquet").replace("'", "''")
    connection.execute(
        f"CREATE OR REPLACE VIEW {table} AS SELECT * FROM read_parquet('{glob}')"
    )

for number in range(1, 23):
    sql = QUERIES[number].sql
    local = run_pylon(sql)
    distributed = run_pylon("--remote", sql)
    local_rows = sorted(normalize_engine_rows(parse_pylon_rows(local.stdout)))
    distributed_rows = sorted(normalize_engine_rows(parse_pylon_rows(distributed.stdout)))
    oracle_rows = sorted(normalized_rows(connection.execute(sql).fetchall()))
    local_matches_oracle = compare_rows(local_rows, oracle_rows)
    distributed_matches_oracle = compare_rows(distributed_rows, oracle_rows)
    if (
        local.returncode != 0
        or distributed.returncode != 0
        or not local_matches_oracle
        or not distributed_matches_oracle
        or local_rows != distributed_rows
    ):
        failed.append(number)
        print(f"Q{number}: FAIL")
        print(f"  local exit: {local.returncode}")
        if local.stderr:
            print(f"  local error: {local.stderr.strip()}")
        print(f"  distributed exit: {distributed.returncode}")
        if distributed.stderr:
            print(f"  distributed error: {distributed.stderr.strip()}")
        print(f"  local matches duckdb: {local_matches_oracle}")
        print(f"  distributed matches duckdb: {distributed_matches_oracle}")
        print(f"  local matches distributed: {local_rows == distributed_rows}")
        print(f"  duckdb rows={len(oracle_rows)}")
    else:
        print(f"Q{number}: PASS")
        for topology, prefix in (("local", ()), ("distributed", ("--remote",))):
            values = []
            for _ in range(runs):
                start = time.perf_counter_ns()
                run_pylon(*prefix, sql)
                values.append((time.perf_counter_ns() - start) / 1_000_000)
            with benchmark_path.open("a", encoding="utf-8") as benchmark:
                benchmark.write(
                    "".join(f"{topology}\t{number}\t{value:.3f}\n" for value in values)
                )

unreachable = subprocess.run(
    ["./target/debug/pylon", "--remote", "SELECT 1"],
    text=True,
    capture_output=True,
    timeout=30,
    env={
        **os.environ,
        "PYLON_WORKERS": "127.0.0.1:1",
        "PYLON_DATA_DIR": str(data_dir),
    },
)
if unreachable.returncode == 0 or not unreachable.stderr.strip():
    failed.append("unreachable-worker")
    print("worker-unreachable: FAIL")
elif "worker 127.0.0.1:1 is unreachable" not in unreachable.stderr:
    failed.append("unreachable-worker")
    print("worker-unreachable: FAIL")
else:
    print("worker-unreachable: PASS")

join_error = run_pylon(
    "SELECT n.n_name FROM nation JOIN region ON n_nationkey = r_name"
)
if (
    join_error.returncode == 0
    or "cannot compare Int64 with Utf8" not in join_error.stderr
):
    failed.append("join-type-error")
    print("join-type-error: FAIL")
else:
    print("join-type-error: PASS")

if failed:
    raise SystemExit(1)
result_path.write_text("PASS\n", encoding="utf-8")
PY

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
