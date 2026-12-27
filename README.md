# dagster-prometheus-exporter

[![Release](https://img.shields.io/github/v/release/HirofumiTsuda/dagster-prometheus-exporter)](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/releases/latest)
[![CI](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/actions/workflows/ci.yml/badge.svg)](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/actions/workflows/ci.yml)
[![Helm e2e](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/actions/workflows/helm-e2e.yml/badge.svg)](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/actions/workflows/helm-e2e.yml)
[![Published chart smoke test](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/actions/workflows/helm-published-smoke.yml/badge.svg)](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/actions/workflows/helm-published-smoke.yml)
[![Artifact Hub](https://img.shields.io/endpoint?url=https://artifacthub.io/badge/repository/dagster-prometheus-exporter)](https://artifacthub.io/packages/helm/dagster-prometheus-exporter/dagster-prometheus-exporter)
[![Grafana dashboard](https://img.shields.io/badge/Grafana%20dashboard-25815-F46800?logo=grafana&logoColor=white)](https://grafana.com/grafana/dashboards/25815-dagster-run-monitoring/)
[![codecov](https://codecov.io/gh/HirofumiTsuda/dagster-prometheus-exporter/graph/badge.svg)](https://codecov.io/gh/HirofumiTsuda/dagster-prometheus-exporter)
[![CodeQL](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/actions/workflows/codeql.yml/badge.svg)](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/actions/workflows/codeql.yml)
[![Security Scan](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/actions/workflows/security-scan.yml/badge.svg)](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/actions/workflows/security-scan.yml)
[![Dagster compatibility](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/actions/workflows/dagster-compat.yml/badge.svg)](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/actions/workflows/dagster-compat.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/HirofumiTsuda/dagster-prometheus-exporter/badge)](https://scorecard.dev/viewer/?uri=github.com/HirofumiTsuda/dagster-prometheus-exporter)
[![Go version](https://img.shields.io/github/go-mod/go-version/HirofumiTsuda/dagster-prometheus-exporter)](go.mod)
[![Go Reference](https://pkg.go.dev/badge/github.com/HirofumiTsuda/dagster-prometheus-exporter.svg)](https://pkg.go.dev/github.com/HirofumiTsuda/dagster-prometheus-exporter)
[![License: MIT](https://img.shields.io/github/license/HirofumiTsuda/dagster-prometheus-exporter)](LICENSE)

See Dagster's run queue, failing jobs, daemons, schedules and sensors in Prometheus, and alert on them. It polls Dagster's GraphQL API, so your pipelines need no change, and a Grafana dashboard and [alert rules](#alerts-without-the-prometheus-operator) come with it.

It exposes run counts, statuses and durations, schedule and sensor state, asset staleness and materialization status, run-queue backlog, op pool concurrency, and code-location load errors as Prometheus metrics. It can also export the numbers an asset records, so a run that succeeds with bad results can alert too: a table that loaded 0 rows, a model whose accuracy dropped, an LLM asset that used far more tokens than usual. It works with both OSS Dagster and [Dagster+](#dagster) (with an API token). A daily check runs it against Dagster 1.9.13 up to the newest release ([Compatibility](#compatibility)).

[![Dagster Run Monitoring dashboard in Grafana](docs/images/grafana-dashboard-top.png)](docs/images/grafana-dashboard.png)

The top of the dashboard. [All panels in one image](docs/images/grafana-dashboard.png).

A rule from the chart, for a run that has waited in the queue too long:

```yaml
- alert: DagsterRunStuckInQueue
  expr: dagster_active_run_duration_seconds{status="queued"} > 600
  for: 5m
```

The chart ships 16 rules like it, off until you set `alerts.enabled`. See [`values.yaml`](charts/dagster-prometheus-exporter/values.yaml).

## Table of Contents

- [Quick Start](#quick-start)
- [Alerting recipes](#alerting-recipes)
- [Example: alert when a table loads 0 rows](#example-alert-when-a-table-loads-0-rows)
- [Example: alert when a model gets worse](#example-alert-when-a-model-gets-worse)
- [Compatibility](#compatibility)
- [The family](#the-family)
- [Motivation](#motivation)
- [Architecture](#architecture)
- [Metrics](#metrics)
- [Endpoints](#endpoints)
- [Usage](#usage)
- [Alerts without the Prometheus Operator](#alerts-without-the-prometheus-operator)
- [Questions and ideas](#questions-and-ideas)
- [Local development](#local-development)
- [Roadmap](#roadmap)
- [License](#license)

## Quick Start

`docker compose up` brings up the entire stack in one shot — a `dagster dev` instance with sample jobs, this exporter, Prometheus, and Grafana with the dashboard above pre-provisioned. No manual setup required.

```sh
docker compose up --build
```

| Service | URL | Notes |
| --- | --- | --- |
| Dagster UI | http://localhost:3000 | Sample jobs defined in `dev/dagster_workspace/`. |
| Exporter metrics | http://localhost:9101/metrics | |
| Prometheus | http://localhost:9090 | Scrapes the exporter using `dev/prometheus/prometheus.docker.yml`. |
| Grafana | http://localhost:3001 | Login `root` / `passw0rd` (local dev only). Dashboard "Dagster Run Monitoring" is auto-provisioned from `dev/grafana/dashboards/dagster-dashboard.json`. |

## Alerting recipes

Start from what you want to be told. Each one has a rule to copy ([all recipes](docs/recipes.md)):

- [The exporter cannot read Dagster](docs/recipes.md#the-exporter-cannot-read-dagster)
- [A run failed, and who is told](docs/recipes.md#a-run-failed-and-who-is-told)
- [A run is stuck or queued too long](docs/recipes.md#a-run-is-stuck-or-queued-too-long)
- [A job did not run when it should have](docs/recipes.md#a-job-did-not-run-when-it-should-have)
- [A schedule, sensor or daemon stopped](docs/recipes.md#a-schedule-sensor-or-daemon-stopped)
- [The run succeeded, but the data is bad](docs/recipes.md#the-run-succeeded-but-the-data-is-bad)

## Example: alert when a table loads 0 rows

A run can succeed while the data is wrong. Dagster marks the run green, and the table it loaded is empty. If the asset records the row count as metadata, this exporter turns it into a series that Prometheus can alert on.

1. **Record the number in the asset.** Any `int` or `float` metadata entry works.

   ```python
   from dagster import MaterializeResult, asset

   @asset
   def orders() -> MaterializeResult:
       rows = load_orders()
       return MaterializeResult(metadata={"row_count": len(rows)})
   ```

2. **List the asset and the label** in the exporter. Nothing is exported until you do, so the series count stays small. With the Helm chart, set a YAML map:

   ```yaml
   assetMetadataValues:
     orders: [row_count]
   ```

   Outside Helm, set `ASSET_METADATA_VALUES='{"orders": ["row_count"]}'`.

3. **Alert on it.** The metric is `dagster_asset_metadata_value`, labeled with `asset_key`, `label` and `partition`.

   ```promql
   dagster_asset_metadata_value{asset_key="orders", label="row_count"} == 0
   ```

   The chart ships this as the `assetMetadataValueZero` alert, disabled by default. Enable it with `--set alerts.enabled=true --set alerts.rules.assetMetadataValueZero.enabled=true`.

A partitioned asset gives one series, for the partition that was materialized last. See [docs/metrics.md](docs/metrics.md#dagster_asset_metadata_value-gauge) for the partition rules, what is skipped, and how to pick which assets to export.

## Example: alert when a model gets worse

The same works for ML. A training asset that records its accuracy, as Dagster's own `project_ml` example does with `final_val_accuracy`, can alert when a training run succeeds but the model got worse:

```yaml
assetMetadataValues:
  digit_classifier: [final_val_accuracy]
```

```promql
dagster_asset_metadata_value{asset_key="digit_classifier", label="final_val_accuracy"} < 90
```

Three trainings of `project_ml`, the second at a learning rate far too low. Grafana shows the accuracy dropping below 90 and coming back:

![Grafana panel of final_val_accuracy over three trainings: 98.2, then 27.6 below the red area under 90, then 97.3](docs/images/ml-accuracy-grafana.png)

and the rule above reaches Alertmanager with the asset and the label it is about:

![Alertmanager with ModelAccuracyLow firing, labeled asset_key="digit_classifier" and label="final_val_accuracy"](docs/images/ml-accuracy-alertmanager.png)

The tokens an LLM asset used work the same way (`dagster-anthropic` and `dagster-openai` record them). See [ML and LLM pipelines](docs/metrics.md#ml-and-llm-pipelines) for the labels, how this was checked, and what it does not do: the value is the latest run's, so there are no totals.

## Compatibility

Pinned against Dagster **1.13.15** (`pyproject.toml`/`uv.lock`, for the local dev stack) — this is the version every metric here has actually been verified against. Dagster's GraphQL API isn't a stable, versioned contract — fields and types can change between releases — so this exporter isn't guaranteed to work against significantly older or newer Dagster versions in general.

That said, a few other versions have been spot-checked against a real instance (every metric family asserted, not just "does it install" — see [issue #67](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/issues/67) for the procedure):

| Dagster version | Result |
| --- | --- |
| 1.9.13 | ✅ Compatible (all collectors scrape without GraphQL errors) — `dagster_daemon_healthy` reports 4 daemon types: no `QUEUED_RUN_COORDINATOR` or `FRESHNESS_DAEMON` yet |
| 1.10.21 | ✅ Compatible (all collectors scrape without GraphQL errors) — 5 daemon types, no `FRESHNESS_DAEMON` yet |
| 1.11.16 | ✅ Compatible — `dagster_daemon_healthy` reports 5 daemon types, not 6 (`FRESHNESS_DAEMON` doesn't exist yet; see [docs/metrics.md](docs/metrics.md)) |
| 1.12.0 | ✅ Compatible |
| 1.12.22 | ✅ Compatible |
| 1.13.0 | ✅ Compatible (all collectors scrape without GraphQL errors) |
| **1.13.15** | ✅ Compatible — the pinned/CI version |
| 1.13.19 | ✅ Compatible |
| 1.13.26 | ✅ Compatible (all collectors scrape without GraphQL errors) — the latest at the time of writing |
| Dagster+ | ✅ The first seven collectors, and the Dagster+-only `agents` collector, scrape successfully against a trial deployment. The `asset_checks` query was run on Dagster+ by hand, but the exporter ran it on open-source Dagster only. Dagster+ reports a build hash as its version, and a partitioned asset's `dagster_asset_stale_status` was not exercised there |

The versions marked "all collectors scrape without GraphQL errors" were checked after `dagster_asset_stale_status` started to select `isPartitioned` (#194), against a minimal code location with partitioned and unpartitioned assets, a schedule and a sensor. That shows every query this exporter makes is accepted, and that a partitioned asset has no `dagster_asset_stale_status` series on any of them. It does not assert every metric family the way the other rows do, since it runs no jobs to trigger the rarer ones.

The [Dagster compatibility workflow](.github/workflows/dagster-compat.yml) repeats that check every day, and on any pull request that changes a query, against 1.9.13, the last patch of 1.10, 1.11 and 1.12, the newest 1.13.x and the newest Dagster release. Run `dev/compat/check.sh '==1.12.22'` to do the same for one version locally.

Versions between these are more likely than not to work too, but haven't been individually verified. If you hit a GraphQL error running against a different version, please [open an issue](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/issues/new/choose).

## The family

| Project | Does |
| --- | --- |
| **dagster-prometheus-exporter** (this one) | Metrics: run counts and durations, schedules and sensors, asset status. It polls Dagster's GraphQL API, so it needs no change to your pipeline. |
| [`dagster-otel`](https://github.com/HirofumiTsuda/dagster-otel) | Traces: a span per op/asset step, and log lines that carry the trace id, with an explicit `@traced()` decorator. Its README has a [combined demo](https://github.com/HirofumiTsuda/dagster-otel#combined-demo-this-project--dagster-prometheus-exporter) with this exporter. |
| [`opentelemetry-instrumentation-dagster`](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster) | The same traces with no `@traced()` in your code: it applies `dagster-otel` to your decorators for you. |
| [`dagster-access-gate`](https://github.com/HirofumiTsuda/dagster-access-gate) | Who did what: an audit log and role-based access control for Dagster OSS, as a reverse proxy in front of `dagster-webserver`. The user comes from your SSO login (JWT/OIDC), and Dagster is not changed. |

## Motivation

Dagster doesn't expose a native Prometheus metrics endpoint. The commonly suggested workaround is to push metrics from inside a run to a [Pushgateway](https://github.com/prometheus/pushgateway) using the [`dagster-prometheus`](https://docs.dagster.io/integrations/libraries/prometheus) resource, but that doesn't fit what we actually want to monitor:

1. Prometheus's own documentation discourages using the Pushgateway as a general pull-to-push workaround — it's meant only for short-lived batch jobs that genuinely can't be scraped, not as a substitute for exposing a scrapeable endpoint.
2. A push happens from code running *inside* a run. If a run is OOM-killed (or otherwise crashes) before it gets there, nothing is ever pushed — so exactly the failure you most want visibility into goes unobserved.
3. Runs sitting in the queue haven't started executing any user code yet, so there's no push to make at all — a push-based approach has no way to report run-queue backlog.

This exporter instead polls Dagster's GraphQL API directly and derives every metric (including queued/active runs) from Dagster's own run state, so none of the above gaps apply.

Metrics are only half the observability picture — for distributed tracing of Dagster ops/assets (span-per-step, correlated log lines), see [`dagster-otel`](https://github.com/HirofumiTsuda/dagster-otel) (same author). Its README has a [combined demo](https://github.com/HirofumiTsuda/dagster-otel#combined-demo-this-project--dagster-prometheus-exporter) running both projects' output side by side in one Grafana dashboard. If you would rather not add decorators, [`opentelemetry-instrumentation-dagster`](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster) applies it for you when you start Dagster through `opentelemetry-instrument`.

## Architecture

```mermaid
flowchart LR
    Dagster["Dagster<br/>(GraphQL API)"]
    Exporter["dagster-prometheus-exporter"]
    Prometheus["Prometheus"]
    Grafana["Grafana"]

    Exporter -- "poll every N seconds<br/>(runsOrError, repositoriesOrError,<br/>workspaceOrError, assetNodes)" --> Dagster
    Prometheus -- "scrape /metrics" --> Exporter
    Grafana -- query --> Prometheus
```

A single Go binary with no external state store: it polls Dagster's GraphQL API on an interval, keeps the result in memory, and serves it from `/metrics`. Scraping (writing that state) and serving `/metrics` (reading it) are decoupled, so a slow or failing Dagster GraphQL call never blocks or breaks a `/metrics` request — it just serves the last known state. Ten collectors (definitions roster, active runs, completed runs, code-location load status, daemon health, asset status, asset checks, asset metadata, backfills, op pool concurrency) run concurrently on every scrape. Because that state is in-memory and per-process, run only one replica - see [`replicaCount`](charts/dagster-prometheus-exporter/README.md#values) in the chart.

For the package layout, why there are ten separate collectors, and how completed-run fetching stays incremental instead of re-scanning everything every cycle, see [docs/architecture.md](docs/architecture.md).

## Metrics

The per-job metrics are labeled with `job_name` and `location` (the Dagster code location the job belongs to), so that jobs with the same name in different code locations don't collide.

A series you expect is not there? See [Why is a series missing?](docs/troubleshooting.md).

Full label reference, edge cases, and design rationale for every metric below: [docs/metrics.md](docs/metrics.md).

| Metric | Type | Description |
| --- | --- | --- |
| `dagster_active_runs` | Gauge | Currently active runs (`queued`/`starting`/`started`) per job. |
| `dagster_active_run_duration_seconds` | Gauge | How long the oldest active run in a job/status has been there — a signal for stuck runs and queue backlogs. |
| `dagster_completed_runs_total` | Counter | Completed runs (`success`/`failure`/`canceled`) per job, since the exporter started. |
| `dagster_last_run_info` | Gauge | Status of each job's most recently completed run (always `1`; status is in the `status` label). A failed attempt that Dagster will retry doesn't count; the retry's result does. |
| `dagster_run_duration_seconds` | Histogram | How long runs take (start to end), per job, for runs that ended in `success` or `failure` — for p95 and "did it get slower". |
| `dagster_run_start_latency_seconds` | Histogram | How long runs wait between creation and start (the run queue included), per job. |
| `dagster_last_run_duration_seconds` | Gauge | Duration of each job's most recently completed run. |
| `dagster_last_run_end_timestamp_seconds` | Gauge | When each job's most recently completed run ended — puts a time on `dagster_last_run_info`, e.g. to alert only on recent failures. |
| `dagster_last_success_timestamp_seconds` | Gauge | When each job last finished a successful run — the batch-job staleness signal ("hasn't succeeded in 26h"). |
| `dagster_job_automation_running` | Gauge | Whether a schedule or sensor that is turned on launches each job (`1`/`0`) — scope alerts to jobs that something still runs. |
| `dagster_job_tags` | Gauge | The job tags selected by `JOB_TAG_LABELS`, as `tag_<key>` labels (always `1`), for filtering or grouping the other per-job metrics by tag. No series unless `JOB_TAG_LABELS` is set. |
| `dagster_daemon_healthy` | Gauge | Whether each Dagster daemon is alive — the only metric that sees a dead scheduler. |
| `dagster_daemon_last_heartbeat_timestamp_seconds` | Gauge | When each daemon last reported a heartbeat. |
| `dagster_code_location_load_error` | Gauge | Whether a code location most recently failed to load. |
| `dagster_run_queue_concurrency_key_backlog` | Gauge | Runs queued behind a tag-based run-queue concurrency limit, per `dagster/concurrency_key` value. |
| `dagster_run_queue_max_concurrent_runs` | Gauge | The queued run coordinator's `maxConcurrentRuns` — the limit that makes runs wait. Absent when the instance has no run queue config. |
| `dagster_auto_materialize_paused` | Gauge | `1` when automation is paused for the whole instance. A new instance starts paused, so `1` is normal where automation is not used. |
| `dagster_op_pool_concurrency_active_slots` | Gauge | Slots currently claimed (steps actively running) against an op/step concurrency pool, per pool — a separate mechanism from the run-queue backlog above. |
| `dagster_op_pool_concurrency_assigned_steps` | Gauge | Steps assigned a slot against a pool but not yet running, per pool. |
| `dagster_op_pool_concurrency_pending_steps` | Gauge | Steps waiting for a slot against a pool, not yet assigned one, per pool. |
| `dagster_op_pool_concurrency_limit` | Gauge | Effective concurrency limit configured for a pool, per pool — divide into active slots for utilization. |
| `dagster_agents` | Gauge | Dagster+ agents by `status` (`running` or `not_running`), the process that launches runs on Dagster+. Dagster+ only: not exported without `DAGSTER_CLOUD_API_TOKEN`. |
| `dagster_agent_last_heartbeat_timestamp_seconds` | Gauge | When the most recent of the Dagster+ agents last sent a heartbeat. Dagster+ only. |
| `dagster_schedule_status` | Gauge | Whether a schedule is currently on or off. |
| `dagster_schedule_last_tick_status` | Gauge | Outcome of a schedule's most recent tick. |
| `dagster_schedule_last_due_timestamp_seconds` | Gauge | When a running schedule was last due, by its cron. Compare with the last tick to find one that was not evaluated. |
| `dagster_schedule_last_tick_timestamp_seconds` | Gauge | When a schedule last ticked, so a stalled schedule is detectable. |
| `dagster_sensor_status` | Gauge | Whether a sensor is currently on or off. |
| `dagster_sensor_last_tick_status` | Gauge | Outcome of a sensor's most recent tick. |
| `dagster_sensor_last_tick_timestamp_seconds` | Gauge | When a sensor last ticked, so a stalled evaluation loop is detectable. |
| `dagster_asset_stale_status` | Gauge | Whether an asset's data is missing, stale, or fresh. |
| `dagster_asset_last_materialization_status` | Gauge | Outcome of an asset's most recently launched materializing run — the only one of the two that shows a failed run, since staleness alone can't tell "failed" from "never run". |
| `dagster_asset_last_materialization_timestamp_seconds` | Gauge | When an asset was last materialized, regardless of outcome — catches a leaf asset that's gone quiet, since stale status alone can't (it's a `code_version` comparison, not elapsed time). |
| `dagster_asset_check_status` | Gauge | Outcome of an asset check's latest execution (`succeeded`, `failed`, `execution_failed`, ...) with its severity, so a check that fails while the run succeeds can alert. |
| `dagster_asset_metadata_value` | Gauge | A numeric metadata value (a row count, a score) an asset recorded on its latest materialization, for the assets and labels listed in `ASSET_METADATA_VALUES`. No series unless it is set. |
| `dagster_asset_metadata_timestamp_seconds` | Gauge | When the materialization behind those values happened. A failed run does not move it, so `time() - metric` is how long the values are stale. |
| `dagster_backfills` | Gauge | Number of backfills in each status (`requested`, `completed_failed`, `canceling`, ...), among the newest ones. Every status is always present. |
| `dagster_backfill_oldest_active_timestamp_seconds` | Gauge | When the oldest backfill that is still active was created. Absent while none is, so `time() - metric` finds a backfill that hangs. |

### Exporter self-health

These report on the exporter itself rather than on Dagster's run state. The first three are labeled `collector` (one of `definitions_roster`, `active_runs`, `completed_runs`, `code_location_status`, `daemon_health`, `asset_status`, `asset_checks`, `asset_metadata`, `backfills`, `op_pool_concurrency`, and `agents` on Dagster+ — see [docs/architecture.md](docs/architecture.md)).

| Metric | Type | Description |
| --- | --- | --- |
| `dagster_exporter_scrape_duration_seconds` | Gauge | Duration of that collector's most recent scrape. |
| `dagster_exporter_last_scrape_success` | Gauge | `1` if that collector's most recent scrape succeeded, `0` if it failed. Absent for a collector turned off with `<COLLECTOR>_ENABLED=false`. |
| `dagster_exporter_scrape_errors_total` | Counter | Total failed scrapes for that collector, since the exporter started. |
| `dagster_exporter_graphql_request_duration_seconds` | Histogram | How long each GraphQL request to Dagster takes, per `operation` (the query name). |
| `dagster_exporter_graphql_request_errors_total` | Counter | How many GraphQL requests to Dagster failed, per `operation` (the query name). |
| `dagster_exporter_build_info` | Gauge | Always `1`; exporter version/commit as labels (`node_exporter`-style build-info idiom). |

### Example output and PromQL examples

What `/metrics` looks like, plus ready-to-use queries and alerts (stuck runs, stale jobs, failing schedules and sensors, pool pressure, a job by owner): [docs/examples.md](docs/examples.md).

## Endpoints

| Endpoint | Purpose | Example response |
| --- | --- | --- |
| `GET /metrics` | Prometheus exposition of all metrics above. | See [Example output](docs/examples.md#example-output). |
| `GET /healthz` | Liveness probe (the chart's [`deployment.yaml`](charts/dagster-prometheus-exporter/templates/deployment.yaml) also points the readiness probe at it, for now). Always returns `200` as long as the process is up — it does not check Dagster connectivity. Scraping and serving are decoupled by design, so `/metrics` keeps serving the last known state through a Dagster outage; gating readiness on Dagster connectivity (via `/readyz`, below) would instead pull the pod out of the Service the moment Dagster has an incident, silencing `dagster_exporter_last_scrape_success` and `dagster_daemon_healthy` at exactly the moment they matter. | `200` `{"status":"healthy"}` |
| `GET /startupz` | For a readiness probe: `503` until every enabled collector has finished its first scrape, successful or not, then `200` for the life of the process. A new pod is then not Ready before it has something to serve, and a later Dagster outage does not take it out of the Service. Each first scrape is bounded by its collector's timeout, so a pod becomes Ready even when Dagster does not answer. Not for a liveness probe. | `200` `{"status":"STARTED"}`, or `503` `{"status":"STARTING"}` |
| `GET /readyz` | Connectivity/diagnostic check, not an ongoing k8s readiness probe (see above) — calls Dagster's GraphQL API and returns `200` only if it responds, `503` otherwise. Useful as a one-shot check after a deploy (`curl .../readyz`; the response also includes the connected Dagster instance's version) and in CI/e2e, where `helm-e2e.yml` uses it to assert the exporter can actually reach a real Dagster instance. | `200` `{"status":"OK","version":"1.13.15"}`, or `503` `{"status":"NOT_READY","error":"..."}` |

## Usage

Install directly with Go:

```sh
go install github.com/HirofumiTsuda/dagster-prometheus-exporter/cmd/exporter@latest
DAGSTER_GRAPHQL_ENDPOINT=http://localhost:3000/graphql exporter
```

Or clone and build it yourself:

```sh
go build -o exporter ./cmd/exporter
DAGSTER_GRAPHQL_ENDPOINT=http://localhost:3000/graphql ./exporter
```

Or pull the published image from GHCR:

```sh
docker run -p 9101:9101 -e DAGSTER_GRAPHQL_ENDPOINT=http://dagster:3000/graphql ghcr.io/hirofumitsuda/dagster-prometheus-exporter:latest
```

The image is built for `linux/amd64` and `linux/arm64`, so the same tag can be pulled on x86 and on ARM nodes such as AWS Graviton.

Or build it yourself:

```sh
docker build -f docker/exporter.Dockerfile -t dagster-prometheus-exporter .
docker run -p 9101:9101 -e DAGSTER_GRAPHQL_ENDPOINT=http://dagster:3000/graphql dagster-prometheus-exporter
```

Or deploy to Kubernetes with the [Helm chart](charts/dagster-prometheus-exporter) ([Artifact Hub listing](https://artifacthub.io/packages/helm/dagster-prometheus-exporter/dagster-prometheus-exporter)), published as an OCI artifact on GHCR:

```sh
helm install my-dagster-exporter oci://ghcr.io/hirofumitsuda/charts/dagster-prometheus-exporter \
  --version 0.1.21 \
  --set env.DAGSTER_GRAPHQL_ENDPOINT=http://dagster-webserver.dagster.svc.cluster.local/graphql
```

Metrics are then available at `http://localhost:9101/metrics`.

### Verifying the image

From v0.10.0, the image on GHCR is signed with [cosign](https://github.com/sigstore/cosign) (keyless, by digest) by the release workflow, and carries an SBOM and a provenance attestation. Earlier images are not signed. To check that an image was built by this repository's `docker-publish.yml` from a release tag:

```sh
cosign verify ghcr.io/hirofumitsuda/dagster-prometheus-exporter:0.10.0 \
  --certificate-identity-regexp '^https://github\.com/HirofumiTsuda/dagster-prometheus-exporter/\.github/workflows/docker-publish\.yml@refs/tags/v.+$' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

To read the attestations:

```sh
docker buildx imagetools inspect ghcr.io/hirofumitsuda/dagster-prometheus-exporter:0.10.0 --format '{{json .SBOM}}'
docker buildx imagetools inspect ghcr.io/hirofumitsuda/dagster-prometheus-exporter:0.10.0 --format '{{json .Provenance}}'
```

The release workflow also scans the image with Trivy before it signs it, and fails on any fixed HIGH or CRITICAL finding. A weekly workflow scans the published image, the Helm chart and the Python lock file.

### Dagster+

The exporter works against a [Dagster+](https://dagster.io/plus) deployment as well as OSS Dagster. Two things differ from the OSS setup above:

1. Point `DAGSTER_GRAPHQL_ENDPOINT` at your deployment's GraphQL URL, which is `https://<org>.dagster.cloud/<deployment>/graphql` (e.g. `https://acme.dagster.cloud/prod/graphql`).
2. Set `DAGSTER_CLOUD_API_TOKEN` to a Dagster+ [API token](https://docs.dagster.io/dagster-plus/deployment/management/tokens/agent-tokens) (an agent or user token). Every request the exporter makes — the scrape queries and the `/readyz` check — then carries it as a `Dagster-Cloud-Api-Token` header, which Dagster+ requires; without it, Dagster+ rejects every call as unauthenticated. The token is read from the environment (never a CLI flag) so it isn't exposed in the process's command line.
3. Raise `DAGSTER_SCRAPING_TIMEOUT_SECONDS` well above its `10` default (and `DAGSTER_SCRAPING_INTERVAL_SECONDS` with it). Dagster+ GraphQL latency is higher than a local OSS webserver, and the two heaviest collectors (`asset_status` and `definitions_roster`) can take tens of seconds: against a large production deployment `asset_status` was measured around 46s, and even a tiny trial deployment hit the 10s default more than once over ~25 minutes. `60`/`90` (timeout/interval) is a reasonable starting point. Instead of slowing everything down, you can raise the limits for just the slow collectors, e.g. `ASSET_STATUS_SCRAPING_INTERVAL_SECONDS=300` and `ASSET_STATUS_SCRAPING_TIMEOUT_SECONDS=120` (same for `DEFINITIONS_ROSTER_*`), and keep the cheap run-state collectors at the default. Scrapes of one collector never overlap: the next one only starts after the current one finishes, so a timeout longer than the interval just stretches the effective interval instead of polling on schedule. To find out which query is slow, look at `dagster_exporter_graphql_request_duration_seconds` by `operation` (see [docs/metrics.md](docs/metrics.md#dagster_exporter_graphql_request_duration_seconds-histogram)). `LOG_LEVEL=debug` adds the response size and the number of asset keys per call. If `GetAssetNodes` dominates, set `ASSET_STALE_STATUS_ENABLED=false` to stop asking for `staleStatus` (the cost grows with the number of assets). On a Dagster+ deployment with about 3000 assets, `asset_status` took 6 to 9s with it and usually 1 to 4s without, but one call without it took 9s, so `ASSET_STATUS_SCRAPING_TIMEOUT_SECONDS=30` leaves room. A collector that times out fails in isolation and is reported via `dagster_exporter_last_scrape_success`; it keeps serving its last-known state, while the collectors that finished in time serve fresh data.

```sh
docker run -p 9101:9101 \
  -e DAGSTER_GRAPHQL_ENDPOINT=https://acme.dagster.cloud/prod/graphql \
  -e DAGSTER_CLOUD_API_TOKEN=agent:acme:your-token \
  -e DAGSTER_SCRAPING_TIMEOUT_SECONDS=60 \
  -e DAGSTER_SCRAPING_INTERVAL_SECONDS=90 \
  ghcr.io/hirofumitsuda/dagster-prometheus-exporter:latest
```

`DAGSTER_CLOUD_API_TOKEN` is optional and empty by default, so leaving it unset keeps the exporter's behavior against OSS Dagster completely unchanged — no auth header is sent.

A few Dagster+ specifics worth knowing:

- **Daemon health:** `dagster_daemon_healthy` works on Dagster+ and reports every daemon type. Only its companion `dagster_daemon_last_heartbeat_timestamp_seconds` is absent, because Dagster+ returns a null `lastHeartbeatTime` for agent-managed daemons and the exporter omits the series rather than emitting a zero. Use `dagster_agents` and `dagster_agent_last_heartbeat_timestamp_seconds` to watch the agent, which is what can be down on Dagster+.
- **`/readyz` version:** on Dagster+ the `version` field in the `/readyz` response body is an internal build hash (e.g. `80a3a302`), not a Dagster release number like `1.13.15`. The readiness check itself is unaffected — this only matters if you were reading that value expecting a semver.
- **Helm:** put the token in a Kubernetes `Secret` and set `dagsterCloudApiToken.existingSecret` to its name; see the chart README's [Dagster+ section](charts/dagster-prometheus-exporter/README.md#dagster). Don't set `env.DAGSTER_CLOUD_API_TOKEN`: `env.*` is rendered into a `ConfigMap`, which would store the token in plain text. This needs chart 0.1.9 or newer; with 0.1.8 or older, `env` is the only way in.

### Behind an authenticated Dagster

Open-source Dagster has no authentication of its own. If you put a proxy in front of it, give the exporter the header that the proxy expects:

```sh
DAGSTER_GRAPHQL_HEADERS='{"Authorization": "Bearer <token>"}'
```

- The exporter only reads, so give it a read-only credential.
- Use `https://`. Over `http://`, the headers cross the network in plain text.
- With [dagster-authkit](https://github.com/maltzsama/dagster-authkit), use a service token: `{"Dagster-Cloud-Api-Token": "<token>"}`. Do not set `DAGSTER_CLOUD_API_TOKEN` for this: it means Dagster+, and turns on a query that open-source Dagster rejects.
- With Helm, put the JSON in a `Secret` and set `dagsterGraphqlHeaders.existingSecret`. `env.*` is rendered into a `ConfigMap`, in plain text.
- The exporter does not log in with a user name and password, and keeps no session cookie.

### Configuration

All configuration is via environment variables (see `internal/config/config.go`):

| Variable | Default | Description |
| --- | --- | --- |
| `PORT` | `9101` | Port the exporter listens on. |
| `DAGSTER_GRAPHQL_ENDPOINT` | `http://127.0.0.1:3000/graphql` | URL of the Dagster GraphQL API to poll. For Dagster+, use the per-deployment endpoint `https://<org>.dagster.cloud/<deployment>/graphql`. |
| `DAGSTER_CLOUD_API_TOKEN` | _(empty)_ | Dagster+ API token. Leave unset for OSS Dagster (whose GraphQL API is unauthenticated). When set, every GraphQL request — including `/readyz` — sends it as a `Dagster-Cloud-Api-Token` header, which Dagster+ requires. See [Dagster+ usage](#dagster). |
| `DAGSTER_GRAPHQL_HEADERS` | _(empty)_ | A JSON object from header name to value, sent on every GraphQL request, `/readyz` included. See [Behind an authenticated Dagster](#behind-an-authenticated-dagster). |
| `DAGSTER_GRAPHQL_CA_FILE` | _(empty)_ | Path to a PEM file with the CA certificate(s) that signed the GraphQL endpoint's certificate, for an endpoint served under a private CA (an internal ingress, a corporate proxy). They are added to the system roots, so a public CA keeps working. A missing file, or one with no certificate in it, fails at startup. There is deliberately no option to skip certificate verification: the Dagster+ token is sent on every request. With the Helm chart, set `dagsterGraphqlCA.existingSecret` or `dagsterGraphqlCA.existingConfigMap` instead of this variable (chart 0.1.13 or newer). |
| `LOOKBACK_WINDOW_MINUTES` | scraping interval | How far back to look for completed runs on the very first scrape only. After that, completed runs are fetched incrementally from the last-seen update time (see [Architecture](#architecture)), so this only matters for the initial backfill of `dagster_completed_runs_total` on startup. The last-run metrics don't depend on it: they are read back from Dagster for every job. |
| `CACHE_TTL_MINUTES` | 20x the `completed_runs` scraping interval | How long a completed run's ID is remembered, to avoid double-counting `dagster_completed_runs_total`. A still-relevant run gets touched (its TTL refreshed) on every scrape, so this really just bounds how many consecutive missed/failed scrapes are tolerated before risking a double count on recovery. Must be at least 2x the `completed_runs` scraping interval, so a single missed scrape can't expire an entry; the exporter refuses to start otherwise. |
| `DAGSTER_SCRAPING_INTERVAL_SECONDS` | `15` | How often each collector polls Dagster's GraphQL API. Applies to every collector that has no `<COLLECTOR>_SCRAPING_INTERVAL_SECONDS` override (see below). |
| `DAGSTER_SCRAPING_TIMEOUT_SECONDS` | `10` | Timeout for one scrape of one collector. Applies to every collector that has no `<COLLECTOR>_SCRAPING_TIMEOUT_SECONDS` override (see below). |
| `<COLLECTOR>_SCRAPING_INTERVAL_SECONDS`, `<COLLECTOR>_SCRAPING_TIMEOUT_SECONDS` | the global value; a collector whose interval is set longer than the global timeout gets that interval as its timeout | Per-collector override of the two settings above. `<COLLECTOR>` is one of `DEFINITIONS_ROSTER`, `ACTIVE_RUNS`, `COMPLETED_RUNS`, `CODE_LOCATION_STATUS`, `DAEMON_HEALTH`, `ASSET_STATUS`, `ASSET_CHECKS`, `ASSET_METADATA`, `BACKFILLS`, `OP_POOL_CONCURRENCY`, and `AGENTS` on Dagster+ (the `collector` label of the self-health metrics, upper-cased). For example `ASSET_STATUS_SCRAPING_INTERVAL_SECONDS=300` polls asset state every 5 minutes while run state stays at the global 15s. Collectors run independently, so a slow one no longer delays the others. |
| `<COLLECTOR>_ENABLED` | `true` | `true` or `false`. `false` turns that collector off: it never queries Dagster, its metrics have no series, and it has no [self-health](#exporter-self-health) series either, so `dagster_exporter_last_scrape_success == 0` stays quiet for it. The startup log names each collector that is off. Use it for a collector you don't need whose query is too expensive on your deployment, such as `ASSET_CHECKS_ENABLED=false` with thousands of asset checks. The dashboard panels and alerts that read a collector's metrics go quiet with it: see the [chart README](charts/dagster-prometheus-exporter/README.md#turning-collectors-off) for which ones. `DEFINITIONS_ROSTER_ENABLED=false` stops the exporter at startup, because the other collectors depend on the jobs it lists. With the Helm chart, list the collectors in `disabledCollectors` instead. |
| `ASSET_STALE_STATUS_ENABLED` | `true` | `true` or `false`. `false` stops the `asset_status` collector from asking Dagster for `assetNodes.staleStatus`, so `dagster_asset_stale_status` has no series. Dagster computes it one asset at a time, which took about 6ms per asset on a Dagster+ deployment: for thousands of assets it is most of `asset_status`' time. The run-based asset metrics are unaffected. See [`dagster_asset_stale_status`](docs/metrics.md#dagster_asset_stale_status-gauge). |
| `JOB_TAG_LABELS` | _(empty)_ | Comma-separated job tag keys to export on [`dagster_job_tags`](docs/metrics.md#dagster_job_tags-gauge), e.g. `owner,team`. Each one becomes a `tag_<key>` label, with any character a label name can't contain replaced by `_` (`dagster/priority` becomes `tag_dagster_priority`). A repeated key is ignored; two different keys that come out as the same label fail at startup. Unset, `dagster_job_tags` has no series. |
| `ASSET_METADATA_VALUES` | _(empty)_ | A JSON object from an asset key to the numeric metadata labels to export for it on [`dagster_asset_metadata_value`](docs/metrics.md#dagster_asset_metadata_value-gauge), e.g. `{"orders": ["row_count", "accuracy"], "dbt/customers": ["dagster/row_count"]}`. A key is the path segments joined by `/`. With the Helm chart, set `assetMetadataValues` as a YAML map and the chart renders the JSON. Unset, the `asset_metadata` collector asks Dagster nothing. A malformed value stops the exporter at startup. |
| `LOG_LEVEL` | `info` | `info` or `debug`. `debug` logs one line per GraphQL call with the operation name, duration and response size (and the number of asset keys for `GetAssetsLatestInfo`), e.g. `debug: graphql GetAssetsLatestInfo took 12.3s, response 277921 bytes, 3000 asset keys`. Asset names, queries and responses are never logged, so the output is safe to share when reporting a slow scrape. |
| `RUNS_PAGE_SIZE` | `500` | Max runs requested per GraphQL call; larger result sets are paged through via cursor. |
| `RUNS_UPDATED_AFTER_SAFETY_MARGIN_MINUTES` | `5` | Overlap subtracted from the incremental fetch watermark, to tolerate runs whose DB commit lands slightly after their `updateTime`. |

## Alerts without the Prometheus Operator

Copy [the standalone default rules](docs/prometheus-rules.yml) to your Prometheus
server and add the file to your existing `prometheus.yml`:

```yaml
rule_files:
  - /etc/prometheus/dagster-prometheus-exporter-rules.yml
```

Check the copied file with `promtool check rules /etc/prometheus/dagster-prometheus-exporter-rules.yml`,
then reload Prometheus. These rules assume the exporter is already scraped; review
their thresholds and labels for your deployment. This file matches what the chart
renders when you set `alerts.enabled=true` without other overrides. Opt-in rules
are not included.

## Questions and ideas

Not sure how to monitor something, or missing a metric? [Start a discussion](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/discussions). You do not need a metric name or a design. Say what you want to see and what you tried.

## Local development

`docker compose up --build` brings up the full stack (see [Quick Start](#quick-start)). Testing against a real Dagster, the Helm chart on kind, and the checks CI runs: [docs/development.md](docs/development.md). To contribute, see [CONTRIBUTING.md](CONTRIBUTING.md).

## Roadmap

The plan is the open issues, ordered by a label on each one:

- [Next: `priority/high`](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/issues?q=is%3Aissue+is%3Aopen+label%3Apriority%2Fhigh)
- [After that: `priority/medium`](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/issues?q=is%3Aissue+is%3Aopen+label%3Apriority%2Fmedium)
- [Backlog: `priority/low`](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/issues?q=is%3Aissue+is%3Aopen+label%3Apriority%2Flow), which is ideas that nobody is waiting for yet, or that need a decision first.

A label moves when the order changes, so this list is always current. What is already done is in the [release notes](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/releases). A request or an idea goes to [Discussions](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/discussions) or a new issue.

## License

MIT — see [LICENSE](LICENSE).
