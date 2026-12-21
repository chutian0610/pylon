#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

ACTIONLINT_VERSION="1.7.12"
SHELLCHECK_VERSION="0.12.0"
OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
MACHINE="$(uname -m)"

case "$MACHINE" in
  arm64 | aarch64)
    ACTIONLINT_ARCH="arm64"
    SHELLCHECK_ARCH="aarch64"
    ;;
  x86_64)
    ACTIONLINT_ARCH="amd64"
    SHELLCHECK_ARCH="x86_64"
    ;;
  *)
    echo "unsupported architecture: $MACHINE" >&2
    exit 2
    ;;
esac

BIN_DIR="target/check-bin/${OS}-${MACHINE}"
mkdir -p "$BIN_DIR"

if [[ ! -x "$BIN_DIR/actionlint" ]]; then
  curl -fsSL "https://github.com/rhysd/actionlint/releases/download/v${ACTIONLINT_VERSION}/actionlint_${ACTIONLINT_VERSION}_${OS}_${ACTIONLINT_ARCH}.tar.gz" |
    tar -xz -C "$BIN_DIR" actionlint
fi

if [[ ! -x "$BIN_DIR/shellcheck" ]]; then
  curl -fsSL "https://github.com/koalaman/shellcheck/releases/download/v${SHELLCHECK_VERSION}/shellcheck-v${SHELLCHECK_VERSION}.${OS}.${SHELLCHECK_ARCH}.tar.xz" |
    tar -xJ -C "$BIN_DIR" --strip-components=1 "shellcheck-v${SHELLCHECK_VERSION}/shellcheck"
fi

"$BIN_DIR/actionlint" -color
"$BIN_DIR/shellcheck" -x --exclude=SC1091 scripts/*.sh

assert_query_selection() {
  local expected="$1"
  shift
  local actual
  actual="$(bash scripts/run_m3_acceptance.sh --print-query-selection "$@")"
  if [[ "$actual" != "$expected" ]]; then
    echo "unexpected M3 query selection" >&2
    printf 'expected:\n%s\n' "$expected" >&2
    printf 'actual:\n%s\n' "$actual" >&2
    exit 1
  fi
}

assert_query_failure() {
  local expected="$1"
  shift
  local actual=""
  local exit_code=0
  actual="$(bash scripts/run_m3_acceptance.sh --print-query-selection "$@" 2>&1)" || exit_code=$?
  if [[ "$exit_code" -ne 2 || "$actual" != *"$expected"* ]]; then
    echo "M3 query parser did not fail as expected (exit: $exit_code)" >&2
    printf '%s\n' "$actual" >&2
    exit 1
  fi
}

assert_query_selection "$(seq 1 22)"
assert_query_selection $'1\n6' --query 1,6
assert_query_selection $'1\n6\n7\n8' --query 1,6 --query 7 8
assert_query_failure "queries must be comma-separated integers" --query 1,,2
assert_query_failure "invalid query number(s): 23; valid: 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22" --query 23
assert_query_failure "--output is only supported by full Q1-Q22 runs" --query 1 --output out.md
