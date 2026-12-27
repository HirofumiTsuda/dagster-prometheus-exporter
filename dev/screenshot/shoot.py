"""Makes activity in the dev stack, then takes the two dashboard screenshots.

Run by dev/screenshot/run.sh, which starts the stack.
"""

import argparse
import base64
import json
import time
import urllib.error
import urllib.request
from datetime import date, timedelta
from pathlib import Path

from PIL import Image
from playwright.sync_api import sync_playwright

DAGSTER = "http://localhost:3000/graphql"
GRAFANA = "http://localhost:3001"
# The admin account docker-compose.yaml gives the local Grafana.
AUTH = "Basic " + base64.b64encode(b"root:passw0rd").decode()
ROOT = Path(__file__).resolve().parents[2]
# The grafana.com variant, so the pictures show what a user imports.
DASHBOARD = ROOT / "docs" / "dagster-dashboard.grafana-com.json"

LAUNCH = """
mutation($params: ExecutionParams!) {
  launchPipelineExecution(executionParams: $params) {
    __typename
    ... on PythonError { message }
  }
}
"""


def request(url, body=None, headers=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data, {"Content-Type": "application/json", **(headers or {})})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def wait_for(what, check, timeout=600):
    deadline = time.time() + timeout
    while True:
        try:
            if check():
                return
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            pass
        if time.time() > deadline:
            raise SystemExit(f"timed out waiting for {what}")
        time.sleep(3)


def dagster_ready():
    query = "{ repositoriesOrError { ... on RepositoryConnection { nodes { name } } } }"
    return bool(request(DAGSTER, {"query": query})["data"]["repositoriesOrError"].get("nodes"))


def launch(job, assets=None, partition=None):
    selector = {
        "repositoryLocationName": "dev-dagster-workspace",
        "repositoryName": "__repository__",
        "jobName": job,
    }
    if assets:
        selector["assetSelection"] = [{"path": [name]} for name in assets]
    params = {"selector": selector, "mode": "default"}
    if partition:
        params["executionMetadata"] = {"tags": [{"key": "dagster/partition", "value": partition}]}
    result = request(DAGSTER, {"query": LAUNCH, "variables": {"params": params}})
    launched = (result.get("data") or {}).get("launchPipelineExecution") or {}
    if launched.get("__typename") != "LaunchRunSuccess":
        raise SystemExit(f"could not launch {job} {assets or ''} {partition or ''}: {result}")


def materialize(*assets, partition=None):
    launch("__ASSET_JOB", list(assets), partition)


def wave(n):
    """One round of runs. The rounds differ, so the graphs are not flat."""
    day = (date.today() - timedelta(days=2 + n % 3)).isoformat()
    region = ("eu", "us")[n % 2]

    # Two more than the limit of one, so that runs queue.
    for _ in range(2 + n % 2):
        launch("heavy_job")
    launch("failing_job")
    launch("quick_job")
    launch("heavy_pool_fanout_job")
    if n % 2 == 0:
        launch("heavy_pool_job")

    materialize("good_asset")
    materialize("bad_asset")
    materialize("daily_table", partition=day)
    materialize("regional_table", partition=region)
    materialize("regional_daily_table", partition=f"{day}|{region}")
    # Every table once, then only the upstream one, which leaves the rest stale.
    if n == 0:
        materialize("raw_customers", "stg_customers", "customers")
    elif n == 2:
        materialize("raw_customers")


def make_activity(minutes):
    end = time.monotonic() + minutes * 60
    n = 0
    # The last rounds end before the screenshot, so the queue has drained a bit.
    while time.monotonic() < end - 90:
        wave(n)
        print(f"wave {n + 1} launched", flush=True)
        n += 1
        time.sleep(min(150, max(0, end - 90 - time.monotonic())))
    time.sleep(max(0, end - time.monotonic()))


def import_dashboard():
    result = request(
        f"{GRAFANA}/api/dashboards/import",
        {
            "dashboard": json.loads(DASHBOARD.read_text()),
            "overwrite": True,
            "inputs": [
                {
                    "name": "DS_PROMETHEUS",
                    "type": "datasource",
                    "pluginId": "prometheus",
                    "value": datasource_uid(),
                }
            ],
        },
        {"Authorization": AUTH},
    )
    return result["importedUrl"]


def datasource_uid():
    sources = request(f"{GRAFANA}/api/datasources", headers={"Authorization": AUTH})
    return next(s["uid"] for s in sources if s["type"] == "prometheus")


def shoot(path, out):
    url = f"{GRAFANA}{path}?from=now-15m&to=now&theme=dark&kiosk"
    with sync_playwright() as p:
        browser = p.chromium.launch()
        # Taller than the dashboard: Grafana draws only the panels in view.
        page = browser.new_page(
            viewport={"width": 1280, "height": 7000},
            device_scale_factor=2,
            extra_http_headers={"Authorization": AUTH},
        )
        page.goto(url)
        page.wait_for_load_state("networkidle")
        page.wait_for_timeout(8000)
        # A panel that is still loading has a bar along its top edge.
        page.wait_for_function(
            """() => !document.querySelector('[aria-label="Panel loading bar"]')""", timeout=60000
        )
        page.wait_for_timeout(2000)
        panels = page.evaluate(
            """() => [...document.querySelectorAll('[data-testid^="data-testid Panel header"]')]
                  .map(e => e.getBoundingClientRect())
                  .map(r => ({top: r.top, bottom: r.bottom}))"""
        )
        # The top picture ends after the second row of panels, not inside one.
        second_row = sorted({panel["top"] for panel in panels})[1]
        second_row_bottom = max(panel["bottom"] for panel in panels if panel["top"] == second_row)
        heights = {
            "grafana-dashboard.png": max(panel["bottom"] for panel in panels) + 16,
            "grafana-dashboard-top.png": second_row_bottom + 8,
        }
        for name, height in heights.items():
            target = out / name
            page.screenshot(path=target, clip={"x": 0, "y": 0, "width": 1280, "height": height})
            # 256 colors: the files are served to every visitor of the README.
            Image.open(target).convert("RGB").quantize(256).save(target, optimize=True)
            print(f"wrote {target}")
        browser.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=float, default=15)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    wait_for("Dagster", dagster_ready)
    wait_for("Grafana", lambda: request(f"{GRAFANA}/api/health")["database"] == "ok")
    make_activity(args.minutes)
    shoot(import_dashboard(), args.out)


if __name__ == "__main__":
    main()
