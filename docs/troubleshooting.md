# Why is a series missing?

Find the collector that exports the metric (the table in [architecture.md](architecture.md), or the [chart README](../charts/dagster-prometheus-exporter/README.md#turning-collectors-off)), then look at its self-health series on `/metrics`:

| What you see for that `collector` | What it means | What to do |
| --- | --- | --- |
| No `dagster_exporter_last_scrape_success` at all | The collector is turned off (`<NAME>_ENABLED=false`), or it is `agents` without `DAGSTER_CLOUD_API_TOKEN`. | The startup log names each collector that is turned off. |
| `last_scrape_success 0`, and no `dagster_exporter_scrape_duration_seconds` | Its first scrape has not finished. | Wait for it. A collector with a slow query can take as long as its timeout. |
| `last_scrape_success 0`, and `dagster_exporter_scrape_errors_total` above 0 | The last scrape failed. What it read before is still served. | `dagster_exporter_graphql_request_errors_total` names the query, and the log has the error. |
| `last_scrape_success 1` | The scrape worked, and there was nothing to export. | See below. |

## The scrape worked, and the series is still not there

- **The thing has not happened yet.** A job that never succeeded has no `dagster_last_success_timestamp_seconds`, a schedule that never ticked has no last tick, and a check that has not run has no status. The [metrics reference](metrics.md) says this for each metric.
- **Dagster reports nothing.** `dagster_run_queue_max_concurrent_runs` is absent without a queued run coordinator.
- **`dagster_asset_metadata_value`:** `ASSET_METADATA_VALUES` is unset, or its asset key or label matches nothing. The log says which, once: `asset metadata: no series for "..."`.
- **`dagster_job_tags` has empty labels:** no job has a tag with a key in `JOB_TAG_LABELS`. A mistyped key looks the same as a job without the tag, and nothing is logged.
- **The collector runs on a long interval.** The series shows what was true at its last scrape.
