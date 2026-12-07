#!/usr/bin/env bash
set -euo pipefail

SCALE_FACTOR="${PYLON_TPCH_SCALE_FACTOR:-1}"
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build -p pylon
PYLON_TPCH_SCALE_FACTOR="$SCALE_FACTOR" bash scripts/run_tpch_acceptance.sh
PYLON_TPCH_SCALE_FACTOR="$SCALE_FACTOR" bash scripts/benchmark_m1.sh \
  --output "docs/benchmarks/m1-sf${SCALE_FACTOR}.md"

printf '\nM1 acceptance complete.\n'
