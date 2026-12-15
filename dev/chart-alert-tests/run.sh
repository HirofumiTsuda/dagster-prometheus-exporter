#!/usr/bin/env bash
# Renders the chart's alert rules with every rule enabled and runs
# alerts_test.yml against them with promtool (pinned in .tool-versions).
# Fails when a rule has no test, so a new rule cannot ship untested.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# Make sure the standalone file still matches the chart defaults.
standalone="$here/../../docs/prometheus-rules.yml"
"$here/render-rules.sh" > "$work/default-rules.yml"
if ! diff -u "$standalone" "$work/default-rules.yml"; then
  echo "Regenerate docs/prometheus-rules.yml with dev/chart-alert-tests/render-rules.sh" >&2
  exit 1
fi
promtool check rules "$standalone"

# Exercise every rule, including ones that ship disabled.
"$here/render-rules.sh" --all > "$work/rules.yml"
cp "$here/alerts_test.yml" "$work/alerts_test.yml"

promtool check rules "$work/rules.yml"

untested=0
for alert in $(grep -E '^\s+- alert:' "$work/rules.yml" | sed -E 's/.*alert: //'); do
  if ! grep -q "alertname: $alert\$" "$here/alerts_test.yml"; then
    echo "no test for $alert in alerts_test.yml" >&2
    untested=1
  fi
done
[ "$untested" -eq 0 ]

cd "$work"
promtool test rules alerts_test.yml
