# Contributing

## Reporting bugs / requesting features

Open a [GitHub issue](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/issues/new/choose) using the appropriate template. For a security vulnerability, see [SECURITY.md](SECURITY.md) instead — don't file a public issue.

## Submitting a pull request

1. Fork the repo and create a branch from `main`.
2. Make your change.
3. Run the checks below locally and make sure they pass.
4. Open a pull request against `main` and fill in the [PR template](.github/PULL_REQUEST_TEMPLATE.md) (`What` / `Why` / `QA` / `Ref`). Link any related issue in the `Ref` section (e.g. `Closes #26`).

CI (`.github/workflows/ci.yml`) runs the same checks on every push and pull request, plus CodeQL static analysis.

## Setting up your toolchain

Go comes from `go.mod` — any Go 1.21+ will fetch the toolchain it names automatically.

The other tools are pinned in [`.tool-versions`](.tool-versions) so that a local run matches CI. With [mise](https://mise.jdx.dev/) installed:

```sh
mise install
```

Installing them another way works too, as long as the versions match `.tool-versions`. They differ enough to matter: golangci-lint v1 and v2 enable different linters by default, and Helm 3 and 4 are separate major versions, so running a different one means checking something CI doesn't.

## Running checks locally

```sh
go build ./...
go vet ./...
golangci-lint run ./...
go test -race ./...
```

For chart changes:

```sh
helm lint --strict charts/dagster-prometheus-exporter
helm template charts/dagster-prometheus-exporter
```

For a change to an alert rule in `values.yaml`, or to a metric label a rule uses:

```sh
dev/chart-alert-tests/run.sh
```

It renders the rules with every rule enabled and runs [`dev/chart-alert-tests/alerts_test.yml`](dev/chart-alert-tests/alerts_test.yml) with `promtool test rules`. Each rule needs a case where it fires and one where it does not, and a rule that matches two series with `on(...)` needs a case with two entities in one location, so a looser match fails. The script fails for a rule with no test. A test also checks the annotations, so when you change a rule's wording, run it once and copy the `got` annotations from its output.

The chart values are the source of truth for the standalone rules. If a change
affects the default output, regenerate and commit the copy:

```sh
dev/chart-alert-tests/render-rules.sh > docs/prometheus-rules.yml
```

The alert test script checks that this file matches the chart and validates it
with Prometheus.

For a change to the Grafana dashboard, edit `dev/grafana/dashboards/dagster-dashboard.json` (keep it `jq`-formatted), then regenerate the grafana.com copy and commit both:

```sh
dev/grafana/build-grafana-com-dashboard.sh
```

CI runs it with `--check` and fails when `docs/dagster-dashboard.grafana-com.json` is out of date. Never edit that file by hand.

## Local development stack

`docker compose up --build` brings up a full stack — a `dagster dev` instance with sample jobs, this exporter, Prometheus, and Grafana — so you can test changes against a real Dagster instance. See [Quick Start](README.md#quick-start) in the README, and [docs/development.md](docs/development.md) for testing against a real Dagster.

`dev/screenshot/run.sh` starts the same stack on empty storage and retakes the dashboard screenshots in `docs/images`. It takes a little over 15 minutes. Stop `docker compose up` first.
