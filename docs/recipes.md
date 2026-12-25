# Alerting recipes

Each recipe starts from a question, names the metrics that answer it, and gives a rule to copy. For what each metric means, see the [metrics reference](metrics.md). For more queries, see [Example output and PromQL examples](examples.md).

- [The exporter cannot read Dagster](#the-exporter-cannot-read-dagster)
- [A run failed, and who is told](#a-run-failed-and-who-is-told)
- [A run is stuck or queued too long](#a-run-is-stuck-or-queued-too-long)
- [A job did not run when it should have](#a-job-did-not-run-when-it-should-have)
- [A schedule, sensor or daemon stopped](#a-schedule-sensor-or-daemon-stopped)
- [The run succeeded, but the data is bad](#the-run-succeeded-but-the-data-is-bad)

## Using a rule

With the Helm chart, `alerts.enabled=true` installs the chart's rules. A rule below that says **in the chart** is one of them. Add any other as a new entry under `alerts.rules`, with all of these fields:

```yaml
alerts:
  enabled: true
  rules:
    assetCheckFailed:        # any name the chart does not use
      enabled: true
      alert: DagsterAssetCheckFailed
      expr: dagster_asset_check_status{status="failed", severity="error"} == 1
      for: 5m
      labels:
        severity: warning
      annotations:
        summary: "Check {{ $labels.check_name }} failed on {{ $labels.asset_key }}"
```

Without the Prometheus Operator, add the rules below to your own rule file, next to [`prometheus-rules.yml`](prometheus-rules.yml).

The thresholds are starting points. Change them to fit how often your jobs run and how long they take.

## The exporter cannot read Dagster

Add this one first. While the exporter cannot read Dagster, it keeps serving what it read last, so the other rules go on judging old values.

```yaml
# in the chart as DagsterExporterScrapeFailing
- alert: DagsterExporterScrapeFailing
  expr: dagster_exporter_last_scrape_success == 0
  for: 10m
  labels:
    severity: warning

# in the chart as DagsterExporterDown
- alert: DagsterExporterDown
  expr: absent(dagster_exporter_build_info)
  for: 5m
  labels:
    severity: critical
```

- The first rule names the collector that fails. When all of them fail, look at Dagster or the network. When one fails, look at its query or its timeout.
- The second is for the exporter itself being gone, when there is no series left for the first to judge.
- To see which query fails, run `sum by (operation) (increase(dagster_exporter_graphql_request_errors_total[5m])) > 0`. It keeps showing a failure for 5 minutes after it is over.

## A run failed, and who is told

There are two different questions.

**Did any run fail?** One alert for each job that had a failed run in the last 10 minutes. It resolves by itself, so it works as a notification.

```yaml
- alert: DagsterRunFailed
  expr: sum by (job_name, location) (increase(dagster_completed_runs_total{status="failure"}[10m])) > 0
  labels:
    severity: warning
  annotations:
    summary: "A run of Dagster job {{ $labels.job_name }} failed"
```

- The window is 10 minutes so that a failure is not lost between two evaluations.
- Every attempt counts, including a failed one that Dagster retries.
- The count starts when the exporter starts. A run that fails while the exporter is down or restarting may not fire this rule. The next one still sees it.

**Is the job still broken?** This one stays on until a later run succeeds. It is **in the chart** as `DagsterJobLastRunFailed`, and it does not fire for a run that Dagster is going to retry.

```yaml
- alert: DagsterJobLastRunFailed
  expr: |
    dagster_last_run_info{status="failure"} == 1
    and on (job_name, location)
    (
      dagster_job_automation_running == 1
      or time() - dagster_last_run_end_timestamp_seconds{status="failure"} < 86400
    )
  for: 5m
  labels:
    severity: warning
```

A job that no schedule or sensor launches would otherwise stay red for ever, so for such a job the alert stops after a day.

**Who is told.** Tag your jobs in Dagster (for example `tags={"owner": "data-team"}`), set `JOB_TAG_LABELS=owner` (`env.JOB_TAG_LABELS` in the chart), and join the tag onto the alert. Alertmanager can then route on `tag_owner`.

```promql
(sum by (job_name, location) (increase(dagster_completed_runs_total{status="failure"}[10m])) > 0)
* on (job_name, location) group_left (tag_owner)
max by (job_name, location, tag_owner) (dagster_job_tags)
```

The join drops every job that has no series in `dagster_job_tags`, so without `JOB_TAG_LABELS` this query returns nothing.

## A run is stuck or queued too long

`dagster_active_run_duration_seconds` is how long the oldest active run of a job has been in its current status.

```yaml
# in the chart as DagsterRunStuckInQueue
- alert: DagsterRunStuckInQueue
  expr: dagster_active_run_duration_seconds{status="queued"} > 600
  for: 5m
  labels:
    severity: warning

- alert: DagsterRunRunningTooLong
  expr: dagster_active_run_duration_seconds{status="started"} > 4 * 3600
  labels:
    severity: warning
```

- Ten minutes in the queue is long when the queue only smooths out bursts. If runs wait for a concurrency limit on purpose, raise it.
- Four hours is a placeholder. There is no good default: set it above your longest normal run, or write one rule per job. `dagster_run_duration_seconds` shows what is normal (see the p95 query in the [metrics reference](metrics.md#dagster_run_duration_seconds-histogram)).
- When every job is queued, look at the daemon first (below).

## A job did not run when it should have

Alert on the time since the last success. This covers a failed run, a run that hangs, and a run that was never launched.

```yaml
# in the chart as DagsterJobNoRecentSuccess, off by default
- alert: DagsterJobNoRecentSuccess
  expr: |
    (time() - dagster_last_success_timestamp_seconds > 26 * 3600)
    and on (job_name, location) dagster_job_automation_running == 1
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "Dagster job {{ $labels.job_name }} has not succeeded in 26 hours"
```

- 26 hours is for a daily job: a day, and two hours of slack. With the chart, set `alerts.rules.jobNoRecentSuccess.enabled=true` after you have checked that it fits your jobs.
- The second line keeps only the jobs that a schedule or sensor that is turned on can launch.
- A job that has **never** succeeded has no series, so this rule does not see it. The failure rules above do, if it ran and failed.

## A schedule, sensor or daemon stopped

```yaml
# Someone turned it off. Add this only for automation that should always be on.
- alert: DagsterScheduleOff
  expr: dagster_schedule_status{status="stopped"} == 1
  for: 15m
- alert: DagsterSensorOff
  expr: dagster_sensor_status{status="stopped"} == 1
  for: 15m

# in the chart as DagsterSensorTickFailing
- alert: DagsterSensorTickFailing
  expr: |
    dagster_sensor_status{status="running"} == 1
    and on (sensor_name, location) dagster_sensor_last_tick_status{status="failure"} == 1
  for: 15m

# in the chart as DagsterSensorTickStale
- alert: DagsterSensorTickStale
  expr: |
    time() - dagster_sensor_last_tick_timestamp_seconds > 300
    and on (sensor_name, location) dagster_sensor_status{status="running"} == 1
  for: 5m

# in the chart as DagsterDaemonHeartbeatStale
- alert: DagsterDaemonHeartbeatStale
  expr: time() - dagster_daemon_last_heartbeat_timestamp_seconds > 120
  for: 2m
  labels:
    severity: critical
```

- The chart also has `DagsterScheduleNotSucceeding`, for a schedule whose last tick failed.
- 300 seconds assumes that every sensor ticks at least that often. A sensor with a longer `minimum_interval_seconds` needs its own threshold.
- A schedule that stays turned on but misses a tick is not reported yet ([#336](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/issues/336)). `DagsterJobNoRecentSuccess` above catches it through the job.

## The run succeeded, but the data is bad

A failed asset check does not fail its run, so no run alert sees it.

```yaml
- alert: DagsterAssetCheckFailed
  expr: dagster_asset_check_status{status="failed", severity="error"} == 1
  labels:
    severity: warning
  annotations:
    summary: "Check {{ $labels.check_name }} failed on {{ $labels.asset_key }}"
```

- With `dagster-dbt`, dbt tests show up as asset checks, so this rule covers them too.
- `severity="error"` leaves out checks that only warn.
- A check has no series between a new materialization of its asset and the check's next run.

To alert on a number that an asset records, such as a table that loaded 0 rows, see the [example in the README](../README.md#example-alert-when-a-table-loads-0-rows).

## How these were checked

Each expression was loaded into Prometheus against the dev stack (open-source Dagster, `docker compose`), the condition was created, and the alert fired. Thresholds and `for` were shortened for the test.

| Condition | How it was created |
| --- | --- |
| The exporter cannot read Dagster, or is gone | the Dagster container, then the exporter container, was stopped |
| A failed run | `failing_job` |
| A queued run, a long run | several `heavy_job` runs behind a limit of 1 |
| Time since the last success | `quick_job`, with a threshold shorter than its one-minute schedule |
| A schedule and a sensor turned off | stopped through GraphQL |
| A failing sensor | `failing_sensor` |
| A sensor and daemons that stop ticking | the daemon process was suspended |
| A failed asset check | `good_asset_no_nulls` |

The owner routing was run with another tag (`dagster/concurrency_key`), because the dev jobs have no `owner` tag. Not checked: a retried run, a failure while the exporter restarts, dbt tests that fail, and Dagster+.
