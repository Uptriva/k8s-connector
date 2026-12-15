#!/bin/sh
set -eu

BIN_NAME="k8s-connector"
DIST="/dist/$BIN_NAME"
BIN_DIR="${CONNECTOR_BIN_DIR:-/connector/bin}"
BIN="$BIN_DIR/$BIN_NAME"

run_dist() {
  exec "$DIST" "$@"
}

if ! mkdir -p "$BIN_DIR" 2>/dev/null; then
  run_dist "$@"
fi

stale=0
if [ ! -x "$BIN" ]; then
  stale=1
elif [ "$DIST" -nt "$BIN" ]; then
  if [ ! -f "$BIN.update-pending" ]; then
    stale=1
  fi
fi

if [ "$stale" = "1" ]; then
  if cp "$DIST" "$BIN.tmp" 2>/dev/null && mv "$BIN.tmp" "$BIN" 2>/dev/null; then
    chmod 755 "$BIN" 2>/dev/null || true
  elif [ ! -x "$BIN" ]; then
    run_dist "$@"
  fi
fi

exec "$BIN" "$@"
