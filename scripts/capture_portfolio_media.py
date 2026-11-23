"""Deterministic Playwright capture script for MarketPulseAI portfolio screenshots and demo video."""

from __future__ import annotations

import shutil
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path

import uvicorn
from playwright.sync_api import Page, sync_playwright

from api.routers import pipeline_read
from tests.e2e.test_dashboard_browser import _build_demo_app

ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = ROOT / "reports" / "portfolio"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _smooth_scroll_to(page: Page, selector: str) -> None:
    page.evaluate(
        """(sel) => {
            const el = document.querySelector(sel);
            if (el) el.scrollIntoView({ behavior: 'smooth', block: 'start' });
        }""",
        selector,
    )
    page.wait_for_timeout(900)


def _record_walkthrough(base_url: str, raw_video_dir: Path) -> None:
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)

        # 1. Capture high-res 1440px portfolio screenshots
        shot_ctx = browser.new_context(
            viewport={"width": 1440, "height": 900}, device_scale_factor=1
        )
        shot_page = shot_ctx.new_page()
        shot_page.goto(base_url, wait_until="networkidle")
        shot_page.locator("#predictionsTableBody tr.pred-row").first.wait_for(state="visible")
        shot_page.locator("#snapshotFeatureTableBody tr").nth(13).wait_for(state="visible")
        shot_page.wait_for_timeout(400)

        # Screenshot 1: Overview + Reticle Chart + Architecture & 6D DQ + Detail
        shot_page.locator("#overview-panel").scroll_into_view_if_needed()
        shot_page.evaluate("window.scrollTo(0, 0)")
        shot_page.wait_for_timeout(250)
        shot_page.screenshot(
            path=str(OUT_DIR / "01_product_overview_and_prediction_detail.png"),
            full_page=True,
        )

        # Screenshot 2: Model Evidence & Walk-Forward Calibration
        shot_page.evaluate(
            "document.querySelector('#evidence-panel').scrollIntoView({ behavior: 'instant', block: 'start' })"
        )
        shot_page.wait_for_timeout(300)
        shot_page.screenshot(
            path=str(OUT_DIR / "02_model_evidence_and_walk_forward.png"),
            full_page=False,
        )

        # Screenshot 3: Stale Input / Failure Recovery & Dark-Ink DQ Alert
        shot_page.evaluate("window.scrollTo(0, 0)")
        shot_page.locator("#statePreviewSelect").select_option("stale")
        shot_page.wait_for_timeout(300)
        shot_page.evaluate(
            "document.querySelector('#dqStudyPlate').scrollIntoView({ behavior: 'instant', block: 'start' })"
        )
        shot_page.wait_for_timeout(300)
        shot_page.screenshot(
            path=str(OUT_DIR / "03_failure_recovery_and_observability.png"),
            full_page=False,
        )
        shot_ctx.close()

        # 2. Record 1280x800 choreographed video walkthrough
        vid_ctx = browser.new_context(
            viewport={"width": 1280, "height": 800},
            record_video_dir=str(raw_video_dir),
            record_video_size={"width": 1280, "height": 800},
        )
        page = vid_ctx.new_page()
        page.goto(base_url, wait_until="networkidle")
        page.locator("#predictionsTableBody tr.pred-row").first.wait_for(state="visible")
        page.locator("#snapshotFeatureTableBody tr").nth(13).wait_for(state="visible")
        page.wait_for_timeout(2200)

        # Playback scrubbing & ticker switch
        page.locator("#playPauseBtn").click()
        page.wait_for_timeout(2600)
        page.locator("#playPauseBtn").click()
        page.locator("#timelineSlider").focus()
        page.locator("#timelineSlider").press("End")
        page.wait_for_timeout(900)

        page.locator("#tickerSelect").select_option("AAPL")
        page.wait_for_timeout(1200)
        page.locator("#tickerSelect").select_option("MSFT")
        page.wait_for_timeout(1200)

        # Interactive 4-stage Architecture Blueprint & 6-Dimension DQ Plate
        _smooth_scroll_to(page, "#architecture-panel")
        page.wait_for_timeout(1400)
        for stage in ("quarantine", "features", "serving", "ingest"):
            page.locator(f'button[data-arch-stage="{stage}"]').click()
            page.wait_for_timeout(1100)

        # Prediction Detail & Immutable Lineage
        _smooth_scroll_to(page, "#detail-panel")
        page.wait_for_timeout(1400)
        page.locator("#predictionsTableBody tr.pred-row").nth(1).click()
        page.locator("#snapshotFeatureTableBody tr").nth(13).wait_for(state="visible")
        page.wait_for_timeout(2200)

        # Model Evaluation Evidence
        _smooth_scroll_to(page, "#evidence-panel")
        page.wait_for_timeout(2600)

        # Edge States & Failure Recovery
        page.evaluate("window.scrollTo({ top: 0, behavior: 'smooth' })")
        page.wait_for_timeout(900)
        page.locator("#statePreviewSelect").select_option("stale")
        page.wait_for_timeout(1800)
        _smooth_scroll_to(page, "#architecture-panel")
        page.wait_for_timeout(1800)
        page.evaluate("window.scrollTo({ top: 0, behavior: 'smooth' })")
        page.wait_for_timeout(700)
        page.locator("#statePreviewSelect").select_option("model_unavailable")
        page.wait_for_timeout(1600)
        page.locator("#statePreviewSelect").select_option("live")
        page.wait_for_timeout(1600)

        vid_ctx.close()
        browser.close()


def main() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    prev_reports = pipeline_read.read_config.evaluation_reports_dir
    prev_manifest = pipeline_read.read_config.bundle_manifest_path

    with tempfile.TemporaryDirectory() as tmp_str:
        tmp_path = Path(tmp_str)
        raw_vid_dir = tmp_path / "video"
        raw_vid_dir.mkdir(parents=True, exist_ok=True)

        app = _build_demo_app(tmp_path)
        port = _free_port()
        config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
        server = uvicorn.Server(config)
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()
        deadline = time.time() + 5.0
        while not server.started and time.time() < deadline:
            time.sleep(0.05)

        try:
            _record_walkthrough(f"http://127.0.0.1:{port}/", raw_vid_dir)
        finally:
            server.should_exit = True
            thread.join(timeout=3.0)
            pipeline_read.read_config.evaluation_reports_dir = prev_reports
            pipeline_read.read_config.bundle_manifest_path = prev_manifest

        webm_files = list(raw_vid_dir.glob("*.webm"))
        if not webm_files:
            raise RuntimeError("Playwright did not produce a recorded .webm video")
        ffmpeg_bin = shutil.which("ffmpeg")
        if not ffmpeg_bin:
            raise RuntimeError("ffmpeg is required to transcode marketpulseai_demo.mp4")

        mp4_out = OUT_DIR / "marketpulseai_demo.mp4"
        subprocess.run(
            [
                ffmpeg_bin,
                "-y",
                "-i",
                str(webm_files[0]),
                "-c:v",
                "libx264",
                "-preset",
                "medium",
                "-crf",
                "23",
                "-r",
                "25",
                "-pix_fmt",
                "yuv420p",
                "-movflags",
                "+faststart",
                "-an",
                str(mp4_out),
            ],
            check=True,
            capture_output=True,
            text=True,
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
