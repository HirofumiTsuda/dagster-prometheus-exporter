# Local development

How to bring up the stack, test the exporter against a real Dagster, and run the checks. For toolchain setup and the PR process, see [CONTRIBUTING](../CONTRIBUTING.md).

See [Quick Start](../README.md#quick-start) to bring up the full stack via `docker compose up --build`.

If you're running the exporter directly on the host (not via `docker compose`) against the Dockerized Dagster/Prometheus stack, use `dev/prometheus/prometheus.host.yml` instead, which scrapes the host via its Docker bridge IP.

## Importing the dashboard manually

If you already have your own Grafana/Prometheus and just want the dashboard, the quickest way is to import it from grafana.com: it's published as [Dagster Run Monitoring (ID 25815)](https://grafana.com/grafana/dashboards/25815-dagster-run-monitoring/). In Grafana, go to **Dashboards → New → Import**, enter `25815`, and pick the Prometheus data source that scrapes this exporter. The dashboard on grafana.com is published from `main` by CI, so it matches `dev/grafana/dashboards/dagster-dashboard.json` shortly after a change is merged.

Or import the JSON from this repository:

1. In Grafana, go to **Dashboards → New → Import**.
2. Upload (or paste the contents of) [`dev/grafana/dashboards/dagster-dashboard.json`](../dev/grafana/dashboards/dagster-dashboard.json) -- works as-is if you have a single, default Prometheus data source configured (same assumption this repo's own `docker compose` stack makes).
3. Point it at a Prometheus data source that's scraping this exporter.

[`docs/dagster-dashboard.grafana-com.json`](dagster-dashboard.grafana-com.json) is the same dashboard, packaged for grafana.com/ArtifactHub-style sharing instead -- it declares a `${DS_PROMETHEUS}` input (via `__inputs`/`__requires`) so Grafana's import wizard prompts you to pick a data source rather than assuming a default one. It is generated from the dashboard in `dev/grafana/dashboards/` by `dev/grafana/build-grafana-com-dashboard.sh`, and CI fails when the committed copy is stale, so a panel is changed in one place. It is a separate file rather than the one above edited in place: `dev/grafana/dashboards/dagster-dashboard.json` is loaded by this repo's own `docker compose` stack via file-based provisioning, which never resolves `${...}` template inputs at all (that substitution only happens through Grafana's own Import wizard/API) -- templating it in place would silently break every panel in local dev.

## Testing a broken code location

To see `dagster_code_location_load_error` actually report `1` (rather than trusting it blind), the repo ships a second, deliberately broken code location (`dev/broken_location/`) plus `dev/workspace.yaml`, which loads it alongside the normal one. It's opt-in: `docker compose up dagster` doesn't pass `-w`, so it keeps using pyproject.toml's `[tool.dagster]` section (the single healthy location) unless you explicitly load `dev/workspace.yaml`.

```sh
# Stop the compose-managed dagster container first if it's running, then:
docker compose run --rm --service-ports --name dagster-prometheus-exporter-dagster-1 dagster \
  uv run --group dbt dagster dev -w /app/dev/workspace.yaml -h 0.0.0.0 -p 3000
```

Then point the exporter at it (either `DAGSTER_GRAPHQL_ENDPOINT=http://localhost:3000/graphql` on the host, or `http://dagster-prometheus-exporter-dagster-1:3000/graphql` from another container on the same compose network) and check `/metrics` for:

```
dagster_code_location_load_error{location="broken_location"} 1
dagster_code_location_load_error{location="dev-dagster-location"} 0
```

## Testing schedule/sensor tick status

Unlike the broken-code-location fixture above, these aren't opt-in. `dev/dagster_workspace/job.py` defines three instigators against a near-instant job, all with `default_status=RUNNING`, so the standard dev stack (`docker compose up`) starts ticking them automatically — no extra setup needed to see `dagster_schedule_status`/`dagster_schedule_last_tick_status`/`dagster_sensor_status`/`dagster_sensor_last_tick_status` report real data within a couple of minutes of startup.

Each produces a different tick status, so all three show up at once and an alert written against the `status` label can be tried out locally:

| Fixture | Tick status | Why |
| --- | --- | --- |
| `quick_job_schedule` | `success` | cron `* * * * *`, launches `quick_job` every minute |
| `quick_job_sensor` | `skipped` | `minimum_interval_seconds=30`, always returns a `SkipReason` |
| `failing_sensor` | `failure` | `minimum_interval_seconds=30`, always raises |

`failing_sensor` logs an error on every evaluation by design — intentional, like `failing_job` and the broken code location, not a sign the dev stack is misconfigured.

## Testing op pool concurrency

Like the broken-code-location fixture, this needs a manual trigger. `dev/dagster_workspace/job.py` defines two jobs behind a `heavy_pool` op/step concurrency pool (`dagster.yaml` sets `concurrency.pools.default_limit: 1`, so the pool has exactly one slot):

| Fixture | What it exercises |
| --- | --- |
| `heavy_pool_job` | One op behind `heavy_pool`. Launch it twice back to back (Dagit → Launchpad, or the GraphQL API) and the second run queues behind the first — but **only as a whole run**; see the note below. |
| `heavy_pool_fanout_job` | Two independent ops behind `heavy_pool`, run with `multiprocess_executor(max_concurrent=2)` so both are actually submitted for execution at once. Launch it once. |

**`dagster_op_pool_concurrency_pending_steps` needs `heavy_pool_fanout_job`, not two launches of `heavy_pool_job`.** Verified live against 1.13.15: a run blocked at the run-queue admission level (two separate `heavy_pool_job` runs contending for the pool) never submits a step for execution at all, so it never shows up as pending — it just stays `QUEUED` as a whole run, same as the tag-based backlog above. Only a step that has actually been submitted and is waiting on a slot counts as pending, which needs two ops *within the same already-started run* contending for one slot — exactly what `heavy_pool_fanout_job` sets up. Launching it once produces all three states simultaneously:

```
dagster_op_pool_concurrency_active_slots{pool="heavy_pool"} 1
dagster_op_pool_concurrency_assigned_steps{pool="heavy_pool"} 1
dagster_op_pool_concurrency_pending_steps{pool="heavy_pool"} 1
```

Also verified live: `concurrency.pools.granularity` has to be `"op"`, not `"run"`, for any of this to be observable at all. Under `"run"` granularity, a pool's limit is still enforced at the run-queue admission level, but the exporter's four metrics — which read `instance.concurrencyLimits`, backed by Dagster's per-step slot-claiming tables — stay at `0` regardless, because run-granularity enforcement never actually claims a per-step slot. `dagster_op_pool_concurrency_limit` is the exception: it always reflects the pool's configured limit either way.

## Testing asset staleness

`good_asset`/`bad_asset` are independent assets with no dependency between them — enough to exercise `dagster_asset_last_materialization_status`, but not the `stale` value of `dagster_asset_stale_status`, which only fires when an asset's *data version* has diverged from its upstream's. `dev/jaffle_shop/` (added in [#98](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/issues/98)) adds a real dependency chain via [dagster-dbt](https://docs.dagster.io/integrations/libraries/dbt) — `raw_customers` (seed) → `stg_customers` (staging model) → `customers` (mart) — for exactly this. See [`dev/jaffle_shop/README.md`](../dev/jaffle_shop/README.md) for what it is and its attribution.

**Re-running the same code does not produce `stale`.** Dagster's staleness for dbt assets is based on a `code_version` — a checksum of the dbt node's compiled SQL/seed file, not a materialization timestamp — so re-running an upstream model whose code hasn't changed leaves its data version unchanged, and nothing downstream becomes stale. To actually see `stale`:

1. Materialize the whole chain: select `raw_customers*` (Dagster's asset-selection DSL — the unbounded-downstream operator is a trailing `*`, not `+`, which only reaches one hop) and materialize. All three report `fresh`.
2. Edit `dev/jaffle_shop/models/staging/stg_customers.sql` (anything that changes its text — even a comment).
3. **Reload the code location before re-materializing.** Verified against a real instance: a running `dagster dev` process does not pick up a `.sql`-only change on its own. Skipping this step doesn't just leave the change invisible — it actively produces a wrong reading, because re-materializing then runs against the new file (an out-of-process `dbt build` re-parses from disk) while the long-running webserver still compares against the *old* code version it loaded at startup. The result: `stg_customers` incorrectly reports `stale` too, alongside `customers` — the desync makes it look like the just-materialized asset is the stale one. Reload first (Dagit → Deployment → the code location → **Reload**, or `mutation { reloadRepositoryLocation(repositoryLocationName: "dev-dagster-workspace") { __typename } }`) and this goes away.
4. Re-materialize only `stg_customers`.
5. Check `/metrics`: `customers` now reports `dagster_asset_stale_status{asset_key="customers",status="stale"} 1`, while `stg_customers`/`raw_customers` correctly stay `fresh`.

## Testing the Helm chart against a real Dagster (kind)

`.github/workflows/helm-e2e.yml` (status: see the badge at the top of the README) installs the chart into a [kind](https://kind.sigs.k8s.io/) cluster against a real Dagster instance and asserts `/readyz`/`/metrics` report real data — `helm lint`/`helm template` (in `helm-lint.yml`) only catch template syntax errors, not "does this chart actually work," and since the exporter image is always built fresh from the current checkout, this also exercises the Go server itself, not just the chart. The Dagster instance is a plain Deployment+Service (`dev/kubernetes/dagster-deployment.yaml`, running the same `docker/dagster-dev.Dockerfile` image as the `docker compose` dev stack) — a CI-only test fixture, not part of the chart itself. Both it and the exporter image are always built from the local checkout, never pulled from a registry, so the test validates the current state of `main`, not whatever was last published.

Runs daily on a schedule, on demand (`workflow_dispatch`), and on PRs that touch the chart, either Docker image, or the Dagster fixture it runs against (`charts/**`, `docker/**`, `dev/**`, `pyproject.toml`, `uv.lock`). Those are the changes `helm lint` can't vouch for, such as whether the pod actually starts under the chart's securityContext, and a contributor sees the result on their own PR. Go-only PRs skip it; the daily run still covers them, since the image is built from the current checkout. A run takes 2-3 minutes. Being a real end-to-end test against real infrastructure, it's still deliberately not a required status check, so a transient failure never blocks a merge.

To reproduce locally:

```sh
kind create cluster --name dagster-exporter-e2e

docker build -f docker/exporter.Dockerfile -t dagster-prometheus-exporter-e2e:exporter .
docker build -f docker/dagster-dev.Dockerfile -t dagster-prometheus-exporter-e2e:dagster .
kind load docker-image dagster-prometheus-exporter-e2e:exporter dagster-prometheus-exporter-e2e:dagster \
  --name dagster-exporter-e2e

kubectl apply -f dev/kubernetes/dagster-deployment.yaml
kubectl rollout status deployment/dagster --timeout=120s

helm install exporter-e2e charts/dagster-prometheus-exporter \
  -f dev/kubernetes/exporter-e2e-values.yaml --wait --timeout=120s

kubectl port-forward svc/exporter-e2e-dagster-prometheus-exporter 9101:9101 &
curl http://localhost:9101/readyz
curl http://localhost:9101/metrics

kind delete cluster --name dagster-exporter-e2e
```

## Verifying the published chart actually installs

`.github/workflows/helm-published-smoke.yml` (status: see the badge at the top of the README) is a narrower, complementary check: it `helm install`s the *latest published* chart straight from GHCR with no `image.tag`/`image.repository` overrides — the same command a first-time user following the README's [Usage](../README.md#usage) section would run — and asserts the pod reaches `Ready`. Unlike `helm-e2e.yml` above, it never builds anything from the local checkout, so it's the only check that would have caught the chart's `appVersion`/published-tag mismatch that shipped in `chart-v0.1.0`–`0.1.2` (see [chart-v0.1.3](https://github.com/HirofumiTsuda/dagster-prometheus-exporter/releases/tag/chart-v0.1.3)): the chart rendered without error and `helm install` reported success either way, since Helm doesn't validate that a container image reference actually resolves — only the pod itself failed to pull it. No real Dagster instance is involved, since `readinessProbe` is `/healthz` (doesn't depend on Dagster connectivity) — this only proves the published defaults produce a container that starts, not full functional correctness.

Scheduled + on-demand rather than per-PR: a PR's chart/image changes aren't published yet, so there'd be nothing new for this check to test until after merge and release anyway.

## Running tests

```sh
go build ./...
go vet ./...
golangci-lint run ./...
go test ./...
```

The `dev/` Python code (used by the local dev stack, not shipped in the exporter itself) is linted separately with [Ruff](https://docs.astral.sh/ruff/):

```sh
uvx ruff check .
```

The Grafana dashboard JSON (`dev/grafana/dashboards/*.json`) is kept `jq`-formatted so diffs stay readable; after editing it, reformat with:

```sh
jq . dev/grafana/dashboards/dagster-dashboard.json > /tmp/dashboard.json && mv /tmp/dashboard.json dev/grafana/dashboards/dagster-dashboard.json
```

CI (`.github/workflows/ci.yml`) runs all of the above — Go steps only when `.go`/`go.mod`/`go.sum` change, the Ruff step only when `.py`/`pyproject.toml` change, the dashboard check only when `dev/grafana/dashboards/**.json` changes — on every push and pull request.
