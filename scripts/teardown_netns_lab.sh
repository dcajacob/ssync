#!/usr/bin/env bash
set -euo pipefail

NS_TX="${NS_TX:-ns_tx}"
NS_RX="${NS_RX:-ns_rx}"

if ! command -v ip >/dev/null 2>&1; then
  echo "missing required command: ip" >&2
  exit 2
fi

if [[ "${EUID}" -ne 0 ]]; then
  echo "teardown_netns_lab.sh requires root (run with sudo)." >&2
  exit 2
fi

# Refuse to remove namespaces without this lab's interface ownership marker.
for ns in "${NS_TX}" "${NS_RX}"; do
  links="$(ip -n "$ns" -j link 2>/dev/null)" || continue
  python3 -c 'import json,sys; marker=sys.argv[1]; raise SystemExit(0 if any(x.get("ifalias") == marker for x in json.loads(sys.argv[2])) else 1)' "ssync-lab:${NS_TX}:${NS_RX}" "$links" || {
    echo "Refusing to remove unowned namespace: $ns" >&2
    exit 2
  }
  ip netns del "$ns"
done

echo "Removed namespaces: ${NS_TX}, ${NS_RX}"
