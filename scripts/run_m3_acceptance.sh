#!/usr/bin/env bash
set -euo pipefail

SCALE_FACTOR="${PYLON_TPCH_SCALE_FACTOR:-0.01}"
WORKERS="${PYLON_M3_WORKERS:-2}"
RUNS="${PYLON_BENCHMARK_RUNS:-1}"
OUTPUT=""
KEEP_DATA="${PYLON_M3_KEEP_DATA:-0}"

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
    *)
      echo "usage: $0 [--workers N] [--runs N] [--output FILE]" >&2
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

./scripts/cargo.sh build -p pylon -p pylon-worker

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
  ./target/debug/pylon-worker --bind "$endpoint" --data-dir "$DATA_DIR" &
  PIDS+=("$!")
  WORKER_ENDPOINTS+=("$endpoint")
done

export PYLON_WORKERS="$(IFS=,; echo "${WORKER_ENDPOINTS[*]}")"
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

PYTHONPATH=scripts .venv/bin/python - "$result_file" "$benchmark_file" <<'PY'
import pathlib
import subprocess
import sys
import time

from tpch_queries import QUERIES

result_path = pathlib.Path(sys.argv[1])
benchmark_path = pathlib.Path(sys.argv[2])
runs = int(sys.argv[3]) if len(sys.argv) > 3 else 1
failed = []


def rendered_rows(stdout: str) -> list[tuple[str, ...]]:
    rows = []
    for line in stdout.splitlines()[2:]:
        if not line.strip() or set(line.strip()) == {"-"}:
            continue
        rows.append(tuple(cell.strip() for cell in line.split("|") if cell))
    return sorted(rows)


for number in range(1, 23):
    sql = QUERIES[number].sql
    local = subprocess.run(
        ["./target/debug/pylon", sql], text=True, capture_output=True, timeout=300
    )
    distributed = subprocess.run(
        ["./target/debug/pylon", "--remote", sql],
        text=True,
        capture_output=True,
        timeout=300,
    )
    if (
        local.returncode != 0
        or distributed.returncode != 0
        or rendered_rows(local.stdout) != rendered_rows(distributed.stdout)
    ):
        failed.append(number)
        print(f"Q{number}: FAIL")
        print(f"  local exit: {local.returncode}")
        if local.stderr:
            print(f"  local error: {local.stderr.strip()}")
        print(f"  distributed exit: {distributed.returncode}")
        if distributed.stderr:
            print(f"  distributed error: {distributed.stderr.strip()}")
    else:
        print(f"Q{number}: PASS")
        values = []
        for _ in range(runs):
            start = time.perf_counter_ns()
            subprocess.run(
                ["./target/debug/pylon", "--remote", sql],
                stdout=subprocess.DEVNULL,
                check=True,
                timeout=300,
            )
            values.append((time.perf_counter_ns() - start) / 1_000_000)
        with benchmark_path.open("a", encoding="utf-8") as benchmark:
            benchmark.write("".join(f"{number}\t{value:.3f}\n" for value in values))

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

from tpch_queries import QUERIES

scale, workers, runs, benchmark_path, output_path = sys.argv[1:]
samples: dict[int, list[float]] = {}
for line in pathlib.Path(benchmark_path).read_text(encoding="utf-8").splitlines():
    number, elapsed = line.split("\t")
    samples.setdefault(int(number), []).append(float(elapsed))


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
    f"- Checks: Q1-Q22 local vs distributed semantic row match",
    "",
    "| Query | Description | Mean (ms) | Median (ms) | Min (ms) | Max (ms) | Samples |",
    "|---|---|---:|---:|---:|---:|---:|",
]
for number in range(1, 23):
    values = samples[number]
    lines.append(
        f"| Q{number} | {QUERIES[number].description} | {statistics.fmean(values):.3f} | "
        f"{statistics.median(values):.3f} | {min(values):.3f} | {max(values):.3f} | {len(values)} |"
    )
report = "\n".join(lines) + "\n"
if output_path:
    destination = pathlib.Path(output_path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(report, encoding="utf-8")
print(report, end="")
PY

printf '\nM3 acceptance complete (%s worker, SF %s).\n' "$WORKERS" "$SCALE_FACTOR"
