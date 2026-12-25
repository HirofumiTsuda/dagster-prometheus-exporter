# Example output and PromQL examples

Running Prometheus without the Operator? Start with the [standalone default alert rules](prometheus-rules.yml). The examples below show how to adapt alerts and queries for specific deployments.

A series you expect is not there? See [Why is a series missing?](troubleshooting.md).

What `/metrics` looks like, and queries and alerts built on it. For what each metric means, see the [metrics reference](metrics.md); for the short list, see the [Metrics section](../README.md#metrics) in the main README.

## Example output

```
dagster_active_runs{job_name="heavy_job",location="dev-dagster-workspace",status="queued"} 0
dagster_active_runs{job_name="heavy_job",location="dev-dagster-workspace",status="started"} 1
dagster_active_runs{job_name="heavy_job",location="dev-dagster-workspace",status="starting"} 0

dagster_active_run_duration_seconds{job_name="heavy_job",location="dev-dagster-workspace",status="queued"} 0
dagster_active_run_duration_seconds{job_name="heavy_job",location="dev-dagster-workspace",status="started"} 5.761711018
dagster_active_run_duration_seconds{job_name="heavy_job",location="dev-dagster-workspace",status="starting"} 0

dagster_completed_runs_total{job_name="heavy_job",location="dev-dagster-workspace",status="canceled"} 0
dagster_completed_runs_total{job_name="heavy_job",location="dev-dagster-workspace",status="failure"} 0
dagster_completed_runs_total{job_name="heavy_job",location="dev-dagster-workspace",status="success"} 12
dagster_completed_runs_total{job_name="failing_job",location="dev-dagster-workspace",status="failure"} 3

dagster_last_run_info{job_name="heavy_job",location="dev-dagster-workspace",status="success"} 1
dagster_last_run_info{job_name="failing_job",location="dev-dagster-workspace",status="failure"} 1

dagster_last_run_duration_seconds{job_name="heavy_job",location="dev-dagster-workspace",status="success"} 32.34893083572388

dagster_last_run_end_timestamp_seconds{job_name="heavy_job",location="dev-dagster-workspace",status="success"} 1.793453592761589e+09
dagster_last_run_end_timestamp_seconds{job_name="failing_job",location="dev-dagster-workspace",status="failure"} 1.793453562533287e+09

dagster_last_success_timestamp_seconds{job_name="heavy_job",location="dev-dagster-workspace"} 1.793453592761589e+09

dagster_job_tags{job_name="heavy_job",location="dev-dagster-workspace",tag_dagster_concurrency_key="heavy_limit"} 1

dagster_run_queue_concurrency_key_backlog{concurrency_key="heavy_limit"} 3

dagster_op_pool_concurrency_active_slots{pool="heavy_pool"} 1
dagster_op_pool_concurrency_assigned_steps{pool="heavy_pool"} 1
dagster_op_pool_concurrency_pending_steps{pool="heavy_pool"} 1
dagster_op_pool_concurrency_limit{pool="heavy_pool",using_default_limit="true"} 1

dagster_schedule_status{schedule_name="daily_refresh",location="dev-dagster-workspace",status="running"} 1

dagster_schedule_last_tick_status{schedule_name="daily_refresh",location="dev-dagster-workspace",status="success"} 1

dagster_sensor_status{sensor_name="new_file_sensor",location="dev-dagster-workspace",status="running"} 1

dagster_sensor_last_tick_status{sensor_name="new_file_sensor",location="dev-dagster-workspace",status="skipped"} 1

dagster_asset_stale_status{asset_key="good_asset",status="fresh"} 1
dagster_asset_stale_status{asset_key="bad_asset",status="missing"} 1

dagster_asset_last_materialization_status{asset_key="good_asset",status="success"} 1
dagster_asset_last_materialization_status{asset_key="bad_asset",status="failure"} 1

dagster_asset_last_materialization_timestamp_seconds{asset_key="good_asset"} 1.788674981623458e+09
dagster_asset_last_materialization_timestamp_seconds{asset_key="bad_asset"} 1.788674993059941e+09
```

## PromQL examples

```promql
# Total active runs across all jobs
sum(dagster_active_runs)

# Failed runs in the last hour, by job
sum by (job_name) (increase(dagster_completed_runs_total{status="failure"}[1h]))

# Success rate over the last 5 minutes
sum(rate(dagster_completed_runs_total{status="success"}[5m]))
/
sum(rate(dagster_completed_runs_total[5m]))

# Jobs whose last run failed
dagster_last_run_info{status="failure"}

# Alert: some job has a run that's been stuck in QUEUED for over 10 minutes.
# dagster_active_runs alone can't tell "5 runs queued, all fine, just churning
# through fast" apart from "5 runs queued, one of them stuck for 2 hours" —
# both look like active_runs{status="queued"} == 5. This catches the latter.
dagster_active_run_duration_seconds{status="queued"} > 600

# Slowest jobs by their most recent run duration
topk(5, dagster_last_run_duration_seconds)

# Alert: a job's last run failed within the last 24 hours. Unlike
# dagster_last_run_info{status="failure"} alone, this stops firing for a job
# that failed and was never run again.
dagster_last_run_info{status="failure"} == 1
and on (job_name, location)
time() - dagster_last_run_end_timestamp_seconds < 24 * 3600

# Alert: a job hasn't succeeded in 26 hours (failed runs, runs that never
# start or hang, a retry that never launched). A job that has never succeeded
# has no series, so this leaves it to the failure alert above.
time() - dagster_last_success_timestamp_seconds > 26 * 3600

# The same, only for jobs that a schedule or sensor still launches: a job
# whose schedule was switched off drops out instead of firing forever
(time() - dagster_last_success_timestamp_seconds > 26 * 3600)
and on (job_name, location) dagster_job_automation_running == 1

# Which concurrency keys currently have a run-queue backlog
dagster_run_queue_concurrency_key_backlog > 0

# Op pool utilization -- how full each pool's claimed slots are
dagster_op_pool_concurrency_active_slots
/
dagster_op_pool_concurrency_limit

# Pools with steps genuinely waiting on a slot right now
dagster_op_pool_concurrency_pending_steps > 0

# Schedules that are turned on but whose last tick wasn't a success
# (covers both a hard failure and a skip)
dagster_schedule_status{status="running"} == 1
and on (schedule_name, location)
dagster_schedule_last_tick_status{status!="success"} == 1

# Sensors that are turned on but whose last tick was a hard failure
# (unlike schedules, "skipped" is a normal, common outcome for a sensor —
# it just means nothing matched that evaluation — so this only flags failure)
dagster_sensor_status{status="running"} == 1
and on (sensor_name, location)
dagster_sensor_last_tick_status{status="failure"} == 1

# Assets whose most recent materializing run failed
# (dagster_asset_stale_status alone can't show this: it's derived from
# assetMaterializations, which only records successful events, so a failing
# asset looks the same as one that has simply never run)
dagster_asset_last_materialization_status{status="failure"}

# Alert: a job the data team owns has been running for over 4 hours
# (with JOB_TAG_LABELS=owner). The per-job metrics carry no tags of their own;
# the join brings in the job's owner tag, and group_left keeps it on the
# result so Alertmanager can route on it.
dagster_active_run_duration_seconds{status="started"}
* on (job_name, location) group_left (tag_owner)
dagster_job_tags{tag_owner="data-team"}
> 4 * 3600
```
