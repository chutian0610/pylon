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
