#!/usr/bin/env bash
# Project:   dfe-receiver
# File:      scripts/check-allocator.sh
# Purpose:   Fail unless a built receiver runs jemalloc with the options the build sets
# Language:  Bash
#
# License:   BUSL-1.1
# Copyright: (c) 2026 HYPERI PTY LIMITED
#
# Usage:
#   scripts/check-allocator.sh <path-to-dfe-receiver-binary>
#
# jemalloc prints the options in force as the process exits, a stripped binary
# included. Cargo.toml and .cargo/config.toml set the ones checked here.

set -euo pipefail

if [[ $# -ne 1 || ! -x "$1" ]]; then
    echo "usage: $0 <path-to-dfe-receiver-binary>" >&2
    exit 1
fi

# A name with no slash is a file here, never one on the PATH.
binary="$1"
[[ "${binary}" == */* ]] || binary="./${binary}"
if ! stats="$(env _RJEM_MALLOC_CONF=stats_print:true "${binary}" --version 2>&1)"; then
    echo "error: ${binary} --version failed: ${stats}" >&2
    exit 1
fi
failed=0
for want in "background_thread: true" "dirty_decay_ms: 1000" "muzzy_decay_ms: 0"; do
    name="${want%%:*}"
    got="$(sed -nE "s/^ *opt\\.(${name}: [^ ]+).*/\\1/p" <<<"${stats}")"
    if [[ "${got}" != "${want}" ]]; then
        echo "error: $1 runs jemalloc with '${got:-no ${name}}', not '${want}'" >&2
        failed=1
    fi
done
[[ "${failed}" -eq 0 ]] && echo "check-allocator: $1 runs jemalloc with the options the build sets"
exit "${failed}"
