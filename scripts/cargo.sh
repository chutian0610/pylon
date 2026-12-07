#!/usr/bin/env bash
set -euo pipefail

export CARGO_HOME="${CARGO_HOME:-$PWD/.cargo-home}"
exec cargo "$@"
