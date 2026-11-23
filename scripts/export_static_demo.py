from __future__ import annotations

import argparse
import json
import logging
import shutil
import urllib.parse
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser(
    description="Export one completed synthetic replay to a static dashboard."
)
parser.add_argument("--base", default="http://127.0.0.1:8000")
parser.add_argument("--run", required=True)
parser.add_argument("--output", type=Path, default=ROOT / "deploy/static-demo")
args = parser.parse_args()
OUT = args.output.resolve()
BASE = args.base.rstrip("/")
RUN = args.run
DATASET = "fixture_smoke_v1"


def request(path: str) -> Any:
    with urllib.request.urlopen(BASE + path, timeout=10) as response:
        return json.load(response)


ready = request("/api/v1/health/ready")
detail = request("/api/v1/runs/" + RUN)
assert ready["ready"] and detail["run"]["status"] == "completed"
assert detail["run"]["dataset_id"] == DATASET and detail["run"]["provenance"] == "synthetic_fixture"
assert detail["run"]["predictions_written"] > 0
runs = request("/api/v1/runs?limit=20")
runs["runs"] = [r for r in runs["runs"] if r["run_id"] == RUN]
runs["total"] = len(runs["runs"])
assert runs["total"] == 1
evidence = request("/api/v1/evidence")
assert not evidence["real_market_validated"] and evidence["real_market_report"] is None
prefix = f"run_id={RUN}&dataset_id={DATASET}"
tickers = request("/api/v1/tickers?" + prefix)
tickers["tickers"].sort(key=lambda ticker: ticker != "MSFT")
snapshot = {
    "/api/v1/health/ready": ready,
    "/api/v1/runs?limit=20": runs,
    "/api/v1/runs/" + RUN: detail,
    "/api/v1/tickers?" + prefix: tickers,
    "/api/v1/evidence": evidence,
}
for ticker in tickers["tickers"]:
    q = prefix + "&ticker=" + urllib.parse.quote(ticker, safe="")
    for endpoint, limit in [("bars", 300), ("predictions", 200)]:
        key = f"/api/v1/{endpoint}?{q}&limit={limit}"
        response = request(key)
        snapshot[key] = response
        if endpoint == "predictions":
            for pred in response["predictions"]:
                path = "/api/v1/predictions/" + urllib.parse.quote(pred["prediction_id"], safe="")
                snapshot[path] = request(path)
OUT.mkdir(parents=True, exist_ok=True)
(OUT / "static").mkdir(exist_ok=True)
for file in ["app.css", "favicon.svg"]:
    shutil.copyfile(ROOT / "api/static" / file, OUT / "static" / file)
if (ROOT / "api/static/fonts").exists():
    shutil.copytree(ROOT / "api/static/fonts", OUT / "static/fonts", dirs_exist_ok=True)
html = (ROOT / "api/static/index.html").read_text()
html = html.replace('href="/static/', 'href="./static/').replace('src="/static/', 'src="./static/')
html = html.replace(
    "<body>",
    '<body>\n    <div style="padding: 10px 20px; background: #25241f; color: #eeeae1; border-bottom: 2px solid #a52f22; text-align: center; font-size: 13px; font-weight: 600;">Interactive historical replay · Synthetic fixture · Snapshot of completed replay · No live backend or market data</div>',
    1,
)
html = (
    html.replace("<dt>Readiness</dt>", "<dt>Snapshot status</dt>")
    .replace("Live API Data", "Recorded replay data")
    .replace(
        "Fetching frozen feature snapshot from /api/v1/predictions/{id}…",
        "Loading recorded feature snapshot…",
    )
)
html = html.replace('<div class="poll-controls">', '<div class="poll-controls" hidden>')
(OUT / "index.html").write_text(html)
js = (ROOT / "api/static/app.js").read_text()
start = js.index("async function fetchJson(url) {")
end = js.index("\nfunction getSelectedRun()", start)
js = (
    js[:start]
    + """const snapshotPromise = fetch(new URL("../snapshot.json", import.meta.url)).then((response) => {
  if (!response.ok) throw new Error("Unable to load replay snapshot");
  return response.json();
});
async function fetchJson(url) {
  const snapshot = await snapshotPromise;
  const payload = snapshot.responses[url];
  return payload === undefined
    ? { ok: false, status: 404, payload: { detail: { message: "Not included in recorded replay." } } }
    : { ok: true, status: 200, payload };
}
"""
    + js[end:]
)
js = js.replace('"Ready (200)"', '"Recorded snapshot"').replace(
    "Fetching frozen feature snapshot from /api/v1/predictions/{id}…",
    "Loading recorded feature snapshot…",
)
(OUT / "static/app.js").write_text(js)
(OUT / "snapshot.json").write_text(
    json.dumps(
        {
            "captured_at": datetime.now(UTC).isoformat(),
            "source": "synthetic_fixture",
            "run_id": RUN,
            "note": "Static historical replay; responses captured from a local completed pipeline run.",
            "responses": snapshot,
        },
        separators=(",", ":"),
    )
    + "\n"
)
(OUT / ".nojekyll").touch()
logging.warning("Built %s with %d captured responses", OUT, len(snapshot))
