#!/bin/bash
# Build the archive tools. First checks that the tools know every transaction type and field type
# xrpld can put on mainnet (tools/watch_protocol.py); stops if one is missing, because the import
# would fail on the first ledger that contains it.
#
# usage: ./build.sh [cargo build arguments, default --release]
#   SKIP_PROTOCOL_CHECK=1 ./build.sh   build without the check
set -euo pipefail
cd "$(dirname "$0")"

if [ "${SKIP_PROTOCOL_CHECK:-}" != 1 ]; then
  set +e; python3 tools/watch_protocol.py; rc=$?; set -e
  case $rc in
    0) ;;
    1) echo "build.sh: stopped: add the types above first (or SKIP_PROTOCOL_CHECK=1)" >&2; exit 1 ;;
    *) echo "build.sh: WARNING: protocol check could not run (offline?); building anyway" >&2 ;;
  esac
fi

cargo build "${@:---release}"
