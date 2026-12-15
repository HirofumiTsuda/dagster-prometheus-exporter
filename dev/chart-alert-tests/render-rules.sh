#!/usr/bin/env bash
# Print the chart's PrometheusRule spec as a standalone rules file.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
chart="$here/../../charts/dagster-prometheus-exporter"
set_args=(--set alerts.enabled=true)

case "${1:-}" in
  "") ;;
  --all)
    # Enable opt-in rules for the behavior tests, not for the published defaults.
    disabled=$(awk '/^  rules:$/ {in_rules=1} in_rules && /^    [A-Za-z]+:$/ {name=$1} in_rules && /^      enabled: false/ {print name}' "$chart/values.yaml" | tr -d ':')
    for rule in $disabled; do
      set_args+=(--set "alerts.rules.${rule}.enabled=true")
    done
    ;;
  *)
    echo "Usage: $0 [--all]" >&2
    exit 2
    ;;
esac

helm template "$chart" "${set_args[@]}" --show-only templates/prometheusrule.yaml |
  awk '
    /^spec:$/ { in_spec=1; next }
    in_spec && /^[^[:space:]]/ { in_spec=0 }
    in_spec && /^  groups:$/ { found_groups=1 }
    in_spec && /^  / { print substr($0, 3) }
    END { if (!found_groups) exit 1 }
  '
