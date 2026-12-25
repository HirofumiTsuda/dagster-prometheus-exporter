# dagster-prometheus-exporter

A Helm chart for [dagster-prometheus-exporter](https://github.com/HirofumiTsuda/dagster-prometheus-exporter), a Prometheus exporter for Dagster run metrics.

## Installing

The chart is published as an OCI artifact to GHCR:

```sh
helm install my-dagster-exporter oci://ghcr.io/hirofumitsuda/charts/dagster-prometheus-exporter \
  --version 0.1.21 \
  --set env.DAGSTER_GRAPHQL_ENDPOINT=http://dagster-webserver.dagster.svc.cluster.local/graphql
```

Or install from a local checkout:

```sh
git clone https://github.com/HirofumiTsuda/dagster-prometheus-exporter.git
helm install my-dagster-exporter ./dagster-prometheus-exporter/charts/dagster-prometheus-exporter \
  --set env.DAGSTER_GRAPHQL_ENDPOINT=http://dagster-webserver.dagster.svc.cluster.local/graphql
```

`env.DAGSTER_GRAPHQL_ENDPOINT` has no sane default for a real deployment and should always be set explicitly. See [values.yaml](values.yaml) for every other setting, which mirror the exporter's own environment variables (see the main [README](../../README.md#configuration)).

## Values

| Key | Default | Description |
| --- | --- | --- |
| `replicaCount` | `1` | Number of exporter pods. Keep at 1 - each replica keeps its own in-memory processed-runs cache, so more than one double-counts `dagster_completed_runs_total` (a `sum()` across replicas multiplies). For availability, rely on Kubernetes restarting the pod instead of adding replicas. |
| `readinessPath` | `/startupz` | Path of the readiness probe. Exporter 0.16.0 and older have no `/startupz`: with such an `image.tag`, set `/healthz`. |
| `image.repository` | `ghcr.io/hirofumitsuda/dagster-prometheus-exporter` | Image to deploy. |
| `image.tag` | `""` (chart's `appVersion`) | Image tag override. |
| `port` | `9101` | Single source of truth for the container port, Service port, and the `PORT` env var. |
| `service.type` | `ClusterIP` | Kubernetes Service type. |
| `env` | `{}` | Environment variables passed to the exporter via a ConfigMap (`envFrom`). Keys match `internal/config/config.go` exactly. Don't put `DAGSTER_CLOUD_API_TOKEN` here; use `dagsterCloudApiToken` below. |
| `assetMetadataValues` | `{}` | A map from an asset key (path segments joined by `/`) to the numeric metadata labels to export on `dagster_asset_metadata_value`, e.g. `orders: [row_count, accuracy]`. The chart renders it as the JSON that `ASSET_METADATA_VALUES` takes; setting both fails the render. Empty exports nothing. See [`dagster_asset_metadata_value`](../../docs/metrics.md#dagster_asset_metadata_value-gauge). |
| `disabledCollectors` | `[]` | Collectors to turn off, by their `collector` label, e.g. `[asset_checks]`. The chart sets `<COLLECTOR>_ENABLED=false` for each one. `definitions_roster`, an unknown name, or a name also set in `env` fails the render. Needs exporter 0.12.0 or newer. See [Turning collectors off](#turning-collectors-off). |
| `dagsterCloudApiToken.existingSecret` | `""` | Name of a Secret holding a Dagster+ API token, passed to the exporter as `DAGSTER_CLOUD_API_TOKEN`. Leave empty for OSS Dagster. See [Dagster+](#dagster). |
| `dagsterCloudApiToken.key` | `token` | Key within that Secret. |
| `dagsterGraphqlHeaders.existingSecret` | `""` | Name of a Secret holding a JSON object of headers, sent on every GraphQL request (`DAGSTER_GRAPHQL_HEADERS`), for a Dagster behind an authenticating proxy. Needs exporter 0.17.0 or newer. |
| `dagsterGraphqlHeaders.key` | `headers` | Key within that Secret. |
| `dagsterGraphqlCA.existingSecret` / `dagsterGraphqlCA.existingConfigMap` | `""` | Name of a Secret or a ConfigMap holding a PEM file of CA certificates, for a GraphQL endpoint served under a private CA. The chart mounts that one key read-only and sets `DAGSTER_GRAPHQL_CA_FILE` to it. Set one of the two, not both. See [Private CA](#private-ca). |
| `dagsterGraphqlCA.key` | `ca.crt` | Key within that Secret or ConfigMap. |
| `resources` | `{}` | Standard pod resource requests/limits. |
| `podSecurityContext` | `runAsNonRoot`, uid/gid `65532`, `RuntimeDefault` seccomp | Pod-level security context, rendered with `toYaml`. Matches the image's numeric user so `runAsNonRoot` can be enforced. Set a key to `null` to omit it, or the whole map to `null` for no block. |
| `securityContext` | non-root, read-only root filesystem, no privilege escalation, drop all capabilities, `RuntimeDefault` seccomp | Container-level security context, rendered with `toYaml`. The exporter writes nothing to disk, so the read-only root filesystem is safe. Lists such as `capabilities.drop` are replaced, not merged: `drop: [NET_RAW]` replaces the default `[ALL]`. |
| `podAnnotations` / `podLabels` | `{}` | Extra pod metadata. |
| `nodeSelector` | `{}` | Node labels the pod must match to be scheduled. |
| `tolerations` | `[]` | Taints the pod tolerates — e.g. for a dedicated monitoring node pool. |
| `affinity` | `{}` | Node/pod affinity and anti-affinity rules. |
| `serviceMonitor.enabled` | `false` | Create a prometheus-operator `ServiceMonitor`. Requires the CRD to already be installed. |
| `serviceMonitor.interval` | `30s` | Scrape interval for the `ServiceMonitor`. |
| `serviceMonitor.additionalLabels` | `{}` | Extra labels on the `ServiceMonitor`, for matching a Prometheus instance's `serviceMonitorSelector`. |
| `alerts.enabled` | `false` | Create a prometheus-operator `PrometheusRule` with a best-practice set of alerts (see below). Requires the CRD to already be installed. |
| `alerts.additionalLabels` | `{}` | Extra labels on the `PrometheusRule` object itself, e.g. for a Prometheus `ruleSelector`. |
| `alerts.rules.<name>` | see `values.yaml` | A complete Prometheus alerting rule (`enabled`/`alert`/`expr`/`for`/`labels`/`annotations`), keyed by name. See below for overriding or adding one. |
| `nameOverride` / `fullnameOverride` | `""` | Override the chart's computed resource name. |

### Dagster+

Dagster+ needs an API token on every request. Create a Secret holding it, then point the chart at it:

```sh
kubectl create secret generic dagster-cloud-api-token --from-literal=token=<your token>

helm install my-dagster-exporter oci://ghcr.io/hirofumitsuda/charts/dagster-prometheus-exporter \
  --set env.DAGSTER_GRAPHQL_ENDPOINT=https://<org>.dagster.cloud/<deployment>/graphql \
  --set dagsterCloudApiToken.existingSecret=dagster-cloud-api-token \
  --set env.DAGSTER_SCRAPING_TIMEOUT_SECONDS=60 \
  --set env.DAGSTER_SCRAPING_INTERVAL_SECONDS=90
```

The token is injected with `secretKeyRef`, so it never lands in the chart's ConfigMap. The chart has no option to create the Secret from a value in `values.yaml`, since that would just move the plain-text token into the values file. Secrets managed by External Secrets, Sealed Secrets, or similar work the same way, as long as the resulting Secret has the configured key. Setting `env.DAGSTER_CLOUD_API_TOKEN` as well is rejected at render time.

See the main README's [Dagster+ section](../../README.md#dagster) for the endpoint format and why the timeout is raised.

### Private CA

An endpoint served under a private CA (an internal ingress, a corporate proxy) needs the exporter to trust that CA. Put the PEM file in a Secret or a ConfigMap you already manage, then point the chart at it:

```sh
kubectl create secret generic corp-ca --from-file=ca.crt=./corp-ca.pem

helm install my-dagster-exporter oci://ghcr.io/hirofumitsuda/charts/dagster-prometheus-exporter \
  --set env.DAGSTER_GRAPHQL_ENDPOINT=https://dagster.corp.example/graphql \
  --set dagsterGraphqlCA.existingSecret=corp-ca
```

The chart mounts only the configured `key` (default `ca.crt`), read-only, and sets `DAGSTER_GRAPHQL_CA_FILE` to it. The certificates are added to the system roots, so a public CA keeps working. A CA certificate is public, so a ConfigMap works as well as a Secret: use `dagsterGraphqlCA.existingConfigMap`, for example for a bundle that trust-manager publishes. Setting both, or setting `env.DAGSTER_GRAPHQL_CA_FILE` as well, is rejected at render time. There is deliberately no option to skip certificate verification.

A file with no certificate in it makes the pod fail at startup with `invalid DAGSTER_GRAPHQL_CA_FILE value`, and a `key` the Secret or ConfigMap lacks leaves the pod in `ContainerCreating` with a `FailedMount` event.

### Alerts (`alerts.enabled`)

Off by default. When enabled, ships sixteen alerts covering daemon liveness, job/asset/schedule/sensor health, run-queue and concurrency-pool backlogs, code location load errors, and the exporter's own health (its scrapes of Dagster, and the exporter itself being down) — the set proposed in [#112](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/issues/112), plus asset/concurrency-pool/run-queue-backlog alerts added afterward to cover every alertable metric in [docs/metrics.md](../../docs/metrics.md) (two metrics -- `dagster_daemon_healthy` and `dagster_schedule_last_tick_timestamp_seconds` -- are deliberately left out, see their own docs for why no single alert on them makes sense). See [values.yaml](values.yaml) for the exact rules.

Three of the sixteen ship **disabled**, because no single threshold fits every installation. `assetMaterializationStale`: unlike sensors (one fixed tick interval), assets in the same cluster can materialize on wildly different cadences. `jobNoRecentSuccess` ("an automated job hasn't succeeded in 26h"): jobs run hourly, daily or weekly. Set `expr`'s threshold to match your own assets or jobs before enabling them; for jobs, a cadence tag exported through `JOB_TAG_LABELS` lets one rule per cadence select its jobs. `assetMetadataValueZero` ("an asset recorded `row_count` = 0"): it sees nothing until `assetMetadataValues` lists the assets and labels, and which label and value mean "wrong" differs per asset. List them first, then enable it and narrow `expr` to your assets.

`jobLastRunFailed` fires while a job's last attempt has failed (a failed attempt that Dagster retries doesn't count). It keeps firing until the job succeeds as long as a schedule or sensor still launches the job, and for 24 hours after the failure otherwise, so a job nobody runs any more doesn't alert forever. It reads `dagster_job_automation_running` and `dagster_last_run_end_timestamp_seconds`, which exporter 0.10.0 introduced, so it needs that version or newer (the chart's default image). With an older `image.tag` those series are missing and the alert never fires.

One job needs care: asset runs started by declarative automation all run in the shared `__ASSET_JOB`, which counts as automated only while `default_automation_condition_sensor` (or another sensor that targets it) is turned on. With that sensor off, the OSS default, a failed `__ASSET_JOB` run alerts for 24 hours like a manual job, and `jobNoRecentSuccess` leaves it out. For asset runs, `assetMaterializationFailed` and `assetMaterializationStale` alert per asset regardless of the sensor.

Each entry under `alerts.rules` is a complete rule (`alert`/`expr`/`for`/`labels`/`annotations`), so a values file only needs to set the fields it's changing — Helm deep-merges maps, and the rest of a built-in rule's defaults pass through untouched. That covers disabling one, tightening or loosening a threshold, or replacing `expr` entirely (e.g. to exclude a specific job/sensor by label). Adding an alert this chart doesn't know about is the same operation: give it a new key with the full rule spec:

```yaml
alerts:
  enabled: true
  rules:
    runStuckInQueue:
      enabled: false # too noisy for our queue depth, handled elsewhere
    sensorTickStale:
      # exclude one hourly sensor from the default 5-minute staleness check
      # (an expr override replaces the whole rule, so keep the running-sensor join)
      expr: |-
        (time() - dagster_sensor_last_tick_timestamp_seconds{sensor_name!="my_hourly_sensor"} > 300)
        and on (sensor_name, location)
        dagster_sensor_status{status="running"} == 1
    myJobNeverRan:
      enabled: true
      alert: MyJobNeverRan
      expr: absent(dagster_last_run_info{job_name="my_job"})
      for: 1h
      labels:
        severity: warning
      annotations:
        summary: my_job has never reported a run
```

### Turning collectors off

`disabledCollectors` turns a collector off, for one you don't need whose query costs too much on your deployment. `asset_checks` is the usual case: its one query resolves every asset's checks, and on a deployment with thousands of them it can take minutes and use up the webserver's database connection pool ([#205](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/issues/205)).

```yaml
disabledCollectors:
  - asset_checks
```

A collector that is off never queries Dagster, and its metrics and its `dagster_exporter_*` self-health series have no series, so `exporterScrapeFailing` stays quiet for it. The panels of the [dashboard](../../docs/dagster-dashboard.grafana-com.json) and the alerts that read those metrics go quiet with it:

| Collector | Metrics | Dashboard panels | Alerts |
| --- | --- | --- | --- |
| `definitions_roster` | `dagster_schedule_*`, `dagster_sensor_*`, `dagster_job_tags`, `dagster_job_automation_running` | Schedule Status, Schedule Last Tick Status, Schedule Tick Age, Sensor Status, Sensor Last Tick Status, Sensor Tick Age, Job Automation | Can't be turned off (see below) |
| `active_runs` | `dagster_active_runs`, `dagster_active_run_duration_seconds`, `dagster_run_queue_concurrency_key_backlog` | Active Runs, Runs in Queue Total, Active Runs by Job and Status, Active Run Duration by Job, Run Queue Backlog by Concurrency Key | `runStuckInQueue`, `runQueueConcurrencyKeyBacklog` |
| `completed_runs` | `dagster_completed_runs_total`, `dagster_last_run_info`, `dagster_last_run_duration_seconds`, `dagster_last_run_end_timestamp_seconds`, `dagster_last_success_timestamp_seconds` | Failed Runs (last 1h), Failed Runs (last 5m), Completed Runs Total, Completed Runs by Job and Status, Latest Run Status, Latest Run Duration by Job, Job Last Success Age | `jobLastRunFailed`, `jobNoRecentSuccess` |
| `code_location_status` | `dagster_code_location_load_error` | Broken Code Locations, Code Location Status | `codeLocationLoadError` |
| `daemon_health` | `dagster_daemon_healthy`, `dagster_daemon_last_heartbeat_timestamp_seconds` | Daemon Health, Daemon Heartbeat Age | `daemonHeartbeatStale` |
| `asset_status` | `dagster_asset_stale_status`, `dagster_asset_last_materialization_status`, `dagster_asset_last_materialization_timestamp_seconds` | Asset Stale Status, Asset Last Materialization Status, Asset Materialization Age | `assetMaterializationFailed`, `assetStale`, `assetMaterializationStale` |
| `asset_checks` | `dagster_asset_check_status` | none | none |
| `asset_metadata` | `dagster_asset_metadata_value`, `dagster_asset_metadata_timestamp_seconds` | Asset Metadata Value, Asset Metadata Age | `assetMetadataValueZero` |
| `backfills` | `dagster_backfills`, `dagster_backfill_oldest_active_timestamp_seconds` | none | none |
| `op_pool_concurrency` | `dagster_op_pool_concurrency_*` | Op Pool Concurrency, Op Pool Concurrency Limit | `opPoolConcurrencyPendingSteps` |
| `agents` (Dagster+) | `dagster_agents`, `dagster_agent_last_heartbeat_timestamp_seconds` | none | none |

Some collectors read another's data:

- `definitions_roster` can't be turned off. `active_runs` reports idle jobs as `0` from its job list, the `completed_runs` and last-run series are kept and pruned per roster job, and the schedule, sensor and job metrics come only from it. Listing it fails the render, and `DEFINITIONS_ROSTER_ENABLED=false` stops the exporter at startup.
- With `code_location_status` off, the roster can't tell a job whose code location fails to load from a deleted one. Such a job's `dagster_completed_runs_total` and `dagster_last_run_info` series are dropped after three rosters instead of being held while the location is broken, so `jobLastRunFailed` goes quiet for exactly those jobs.
- `jobLastRunFailed` and `jobNoRecentSuccess` also read `dagster_job_automation_running` from the roster, so they need both it and `completed_runs`.

Exporter versions before 0.12.0 ignore `<COLLECTOR>_ENABLED`, so with an older `image.tag` the collectors keep running.

## Notes

- `livenessProbe` is `/healthz` and `readinessProbe` is `/startupz` (`readinessPath`), which turns `200` once every collector has scraped once and stays so. Neither is `/readyz`: they don't depend on Dagster connectivity, so a Dagster outage doesn't pull the exporter pod out of the Service's endpoints. Doing so would stop Prometheus from scraping it at all, defeating the point of the exporter continuing to serve last-known state during an outage (see the main README's Motivation section).
- A `checksum/config` pod annotation triggers a rollout whenever `env` changes, since `envFrom`-injected variables are otherwise only read once at container start.
- That checksum doesn't cover the Secret referenced by `dagsterCloudApiToken.existingSecret` or `dagsterGraphqlHeaders.existingSecret`, nor the Secret or ConfigMap referenced by `dagsterGraphqlCA`. After rotating the token or the CA, restart the pod (`kubectl rollout restart deployment/<name>`) or use a tool like Reloader.
