#!/usr/bin/env bash
set -euo pipefail

SCALE_FACTOR="${PYLON_TPCH_SCALE_FACTOR:-1}"
./scripts/check_env.sh
./scripts/cargo.sh fmt --all -- --check
./scripts/cargo.sh clippy --workspace --all-targets -- -D warnings
./scripts/cargo.sh test --workspace
./scripts/cargo.sh build -p pylon
PYLON_TPCH_SCALE_FACTOR="$SCALE_FACTOR" bash scripts/run_tpch_acceptance.sh
PYLON_TPCH_SCALE_FACTOR="$SCALE_FACTOR" bash scripts/benchmark_m1.sh \
  --output "docs/benchmarks/m1-sf${SCALE_FACTOR}.md"

printf '\nM1 acceptance complete.\n'
