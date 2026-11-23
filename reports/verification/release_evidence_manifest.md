# MarketPulseAI — Release Evidence Manifest & Verified Resume Bullets

**Generated:** 16 November 2026  
**Evidence review:** 17 November 2026

**Machine-Readable Manifest:** [`reports/verification/release_evidence_manifest.json`](release_evidence_manifest.json)  
**Contract:** `mp_1m_5m_price_v1` (`1.0.0`)

**Status: local engineering demo; full release gates remain open.** Main CI is verified for `4fd6caf7a4e6bbb8cfc56849199259211dce3c4e`. Public HTTPS deployment and recovery media from the measured run are pending. Historical local measurements retain their original run/image identities; they are not all measurements of this commit. The documentation corrections dated 17 November are working-tree changes outside that CI run.

---

## 1. Cryptographic & Execution Bindings

| Component | Identifier / Digest | Verification Artifact |
|---|---|---|
| **Reviewed Candidate & GitHub Actions CI** | `main`, commit `4fd6caf7a4e6bbb8cfc56849199259211dce3c4e`; run [`43914882113`](https://github.com/Reiii0-0/MarketPulseAI/actions/runs/43914882113) — **3/3 jobs green** (`quality-and-tests` 38 s, `browser-e2e-ui` 45 s, `compose-integration-recovery` 570 s). PR #1 merged on 16 November at 17:06:50 UTC. | [`github_ci_main_20261117.json`](github_ci_main_20261117.json), retrieved from GitHub on 17 November |
| **Historical CI Evidence** | Run `43906352303`, commit `45ff309e2bc97d2e2f9ef3c493da050ada266c9a`; retained as the earlier verification record | [`github_ci_remote_20261116.json`](github_ci_remote_20261116.json) |
| **API & Worker Release Image** | `marketpulseai-api:local-finalization-20261116` (`sha256:5c08e8d79aa03f18f30f6703760f7e94b66324e813256f024b43c58c7b44f2bc`) | [`image_rollback_20261116.json`](image_rollback_20261116.json) |
| **API & Worker Rollback Image** | `marketpulseai-api:before-local-finalization-20261116` (`sha256:1093d431396529b1be4ac2893befca4106f47fca8e37c3c0df86bce442e0745e`) | [`image_rollback_20261116.json`](image_rollback_20261116.json) |
| **Public Smoke Fixture (`fixture_smoke_v1`)** | `data/fixtures/smoke_1m_v1.csv` (`89` rows, SHA-256 `8828a7756f7a69de72ac67dacc2715323088c1c3b50f1638be3ae1d6fab8e4be`) | [`repair_e2e.json`](repair_e2e.json) |
| **Local Compose Bundle & Runs** | Bundle `mp_1m_5m_price_v1_fixture_smoke_v1_8d766b1f` · Runs `replay-compose-1794841520` & `replay-compose-1794841520-second` (`89` bars/run, `178` snapshots, `10` predictions/run, `0` pending); separate from the main CI execution | [`repair_e2e.json`](repair_e2e.json) |
| **Private Real-Data Evaluation (`kibot_ibm_20261116`)** | `24,531` 1-minute `IBM` bars across `63` sessions (`3` expanding folds, `17,865` pre-holdout samples, `4,468` holdout samples, `315 s` purge) | `reports/private/kibot_ibm_20261116/reproduction_check.json` |
| **Walkthrough Video (36.24 s)** | [`reports/portfolio/marketpulseai_demo.mp4`](../portfolio/marketpulseai_demo.mp4) (`1280x800`, H.264, `25` fps, `2,818,589` bytes). Hash and media metadata verified; capture run and recovery sequence are not attested. | [`release_evidence_manifest.json`](release_evidence_manifest.json) |
| **Product Screenshot** | [`01_product_overview_and_prediction_detail.png`](../portfolio/01_product_overview_and_prediction_detail.png) (`1440x2215`); visible run `replay-compose-1794841520-second` and bundle match the local Compose evidence | [`repair_e2e.json`](repair_e2e.json) |
| **Model Evidence Screenshot** | [`02_model_evidence_and_walk_forward.png`](../portfolio/02_model_evidence_and_walk_forward.png) (`1440x961`); synthetic smoke evaluation with bundle `mp_1m_5m_price_v1_fixture_smoke_v1_8d766b1f` | [`release_evidence_manifest.json`](release_evidence_manifest.json) |
| **Stale-Input UI Preview** | [`03_failure_recovery_and_observability.png`](../portfolio/03_failure_recovery_and_observability.png) (`1440x960`); `Preview: Stale / Expired Input` on `replay-smoke-1`. Illustrates a UI state, not runtime failure/recovery or run isolation. | Actual runtime recovery is recorded separately in [`repair_e2e.json`](repair_e2e.json) |

---

## 2. Available Verification and Open Release Gates

The checked items below summarize existing executions, not new tests performed during the 17 November documentation review. They do not mean that all release gates have been met on one candidate.

- [x] **Clean bootstrap (`make demo`):** Completes without provider API keys; warm/fresh state reaches ready predictions in **57.763 s** (`78.551 s` total including bundle prep & dbt; [`demo_fresh_state.json`](demo_fresh_state.json)). Cold `--no-cache` dependency sync (**170.376 s**) and `--no-cache` Docker build (**785.013 s**) measured separately ([`cold_build_and_download_20261116.json`](cold_build_and_download_20261116.json)).
- [x] **Deterministic replay & run isolation:** Two consecutive Compose replay runs produce identical per-run business counts (**89 bars, 89 snapshots, 10 predictions, 0 pending**) without duplicating global raw events ([`repair_e2e.json`](repair_e2e.json)).
- [x] **Fault recovery & redaction:** Duplicate Kafka messages are ignored (`ON CONFLICT DO NOTHING`), malformed payloads have secret tokens redacted before quarantine (`raw.ingestion_quarantine`), and database/worker restarts resume from checkpoints with zero duplicate predictions ([`repair_e2e.json`](repair_e2e.json)).
- [x] **Time-boundary checks & SQL/Python parity:** The recorded suites cover future append, late arrival, and split boundaries. `14` canonical price features computed in PostgreSQL over `marts.final_bars` match the Python reference calculator with **0 hash mismatches** across `24,531` bars (`394.012 ms` SQL execution); dbt passed **11 models + 116 data quality tests**. These checks establish behavior for the tested cases.
- [x] **Purged walk-forward evaluation on real data:** Evaluated across **63 trading sessions** (`24,531` 1-minute `IBM` bars, `3` folds, `315 s` label maturity purge, `4,468` untouched holdout samples). `xgboost` won validation selection; `prior_baseline` achieved the lowest holdout Brier score (`0.249998` vs. `0.250077`) and is reported transparently without holdout retuning.
- [x] **Sustained 5-minute read API latency:** **3,000 requests** at **10.0 req/s** (concurrency 4) completed with **0 errors**, **p50 5.34 ms / p95 9.22 ms / p99 10.30 ms**, and scheduled-arrival **p95 9.30 ms** against the ≤ 300 ms budget ([`read_api_5min_20261116.json`](../benchmarks/read_api_5min_20261116.json)).
- [x] **1× four-ticker replay latency:** **20/20 predictions** across `AAPL`, `MSFT`, `NVDA`, and `TSLA` achieved **p50 0.265 s / p95 0.589 s** from DB bar finalization to prediction read against the ≤ 15 s budget ([`replay_latency_4ticker_20261116.json`](../benchmarks/replay_latency_4ticker_20261116.json)).
- [x] **TLS isolation & rollback:** Read-only Caddy TLS overlay passed **7/7 HTTPS tests** ([`tls_local_20261116.json`](tls_local_20261116.json)), and live API + worker image rollback preserved all `358` bars / `60` predictions ([`image_rollback_20261116.json`](image_rollback_20261116.json)).
- [x] **Main candidate CI:** GitHub reports all three jobs successful on commit `4fd6caf`; the existing run was retrieved directly on 17 November ([`github_ci_main_20261117.json`](github_ci_main_20261117.json)).
- [ ] **Public HTTPS deployment:** Target `mp.arrete.me` on the owner's homelab/VPS, deferred by the owner on 17 November because the server is powered off. No DNS changes or public URL verification have occurred. A fresh local [bootstrap](mp_arrete_bootstrap_20261117.json) and [API/browser preflight](mp_arrete_preflight_20261117.json) passed with 10 predictions and 116 dbt checks. These localhost checks do not satisfy the public deployment gate.
- [ ] **Recovery media from the measured run:** Replace or supplement the clearly labeled UI preview with an actual fault/recovery recording, and record the video run ID, image, and bundle in the JSON manifest.
- [ ] **One-candidate release verification:** Bind the public demo, media, quickstart, integration, and rollback evidence to the final candidate before marking the release complete. Existing local benchmark/image records remain historical evidence.

---

## 3. Verified CV / Resume Bullet Points (Strictly Grounded in Measured Figures)

These bullets summarize measured experiments for a Data Engineer or Machine Learning Engineer resume. Public runtime reports are committed; the IBM evaluation and SQL profile remain private, with aggregate results recorded in the manifest. The figures describe the recorded workloads, not production capacity or trading profitability:

- **Streaming Data Pipeline & Fault Recovery:** Built an availability-ordered market replay and ingestion pipeline in Python, Apache Kafka (KRaft), PostgreSQL 15, and dbt (`11` models, `116` data tests) with business-key deduplication, secret-redacted poison-message quarantine, and transactional offset barriers; verified zero lost or duplicated events across database outages and worker restarts in Docker Compose CI.
- **Zero-Skew Feature Engineering:** Unified training and serving feature logic under a single canonical PostgreSQL SQL definition (`14` 1-minute OHLCV indicators) frozen into write-once snapshots with SHA-256 hashes, achieving `0` hash mismatches across `24,531` historical bars (`394 ms` SQL execution) and `0.589 s` p95 bar-finalization-to-prediction latency across 4 concurrent tickers at 1× replay speed.
- **Time-Aware ML Evaluation & Serving:** Implemented a purged expanding walk-forward evaluator (`315 s` horizon + grace purge) comparing calibrated XGBoost, logistic regression, and prior baselines across `63` intraday trading sessions (`24,531` bars, `4,468` untouched holdout samples) with atomic symlinked model bundles, SHA-256 artifact verification, and explicit `NO_SIGNAL` abstention bands.
- **Read API & Observability:** Delivered a read-only FastAPI service, zero-dependency single-page inspection UI, Caddy TLS proxy overlay, and provisioned Grafana 10.4 alerting stack sustaining `10.0 req/s` over 5 minutes (`3,000` requests, concurrency 4) on localhost at **p50 5.34 ms / p95 9.22 ms** latency with `0` errors and `57.8 s` warm bootstrap time.
