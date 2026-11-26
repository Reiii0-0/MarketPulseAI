const SVG_NS = "http://www.w3.org/2000/svg";

const state = {
  readiness: null,
  runs: [],
  selectedRunId: null,
  runDetail: null,
  tickers: [],
  selectedTicker: null,
  barsChrono: [],
  predictionsChrono: [],
  predictionDetailsById: new Map(),
  selectedPredictionId: null,
  outcomesSummary: null,
  evidence: null,
  scrubIndex: 0,
  playing: false,
  playTimer: null,
  pollTimer: null,
  previewMode: "live",
  selectedArchStage: "ingest",
  activeDemoStep: "horizon",
  lastError: null,
};

const dom = {
  contractHeaderText: document.getElementById("contractHeaderText"),
  datasetModeBadge: document.getElementById("datasetModeBadge"),
  realMarketGateBadge: document.getElementById("realMarketGateBadge"),
  logicalClockValue: document.getElementById("logicalClockValue"),
  datasetEndValue: document.getElementById("datasetEndValue"),
  readinessBadge: document.getElementById("readinessBadge"),
  syntheticBanner: document.getElementById("syntheticBanner"),
  syntheticBannerTitle: document.getElementById("syntheticBannerTitle"),
  syntheticBannerBody: document.getElementById("syntheticBannerBody"),
  pollToggle: document.getElementById("pollToggle"),
  refreshBtn: document.getElementById("refreshBtn"),
  runSelect: document.getElementById("runSelect"),
  tickerSelect: document.getElementById("tickerSelect"),
  stepBackBtn: document.getElementById("stepBackBtn"),
  playPauseBtn: document.getElementById("playPauseBtn"),
  stepForwardBtn: document.getElementById("stepForwardBtn"),
  timelineSlider: document.getElementById("timelineSlider"),
  speedSelect: document.getElementById("speedSelect"),
  playbackTimestampLabel: document.getElementById("playbackTimestampLabel"),
  statePreviewSelect: document.getElementById("statePreviewSelect"),
  demoGuideCaption: document.getElementById("demoGuideCaption"),
  globalAlertBanner: document.getElementById("globalAlertBanner"),
  globalAlertTitle: document.getElementById("globalAlertTitle"),
  globalAlertMessage: document.getElementById("globalAlertMessage"),
  retryBtn: document.getElementById("retryBtn"),
  inputFreshnessBadge: document.getElementById("inputFreshnessBadge"),
  postFitBadge: document.getElementById("postFitBadge"),
  kpiSignal: document.getElementById("kpiSignal"),
  kpiSignalSub: document.getElementById("kpiSignalSub"),
  kpiProbUp: document.getElementById("kpiProbUp"),
  kpiProbNotUp: document.getElementById("kpiProbNotUp"),
  kpiCoverage: document.getElementById("kpiCoverage"),
  kpiAbstainCount: document.getElementById("kpiAbstainCount"),
  kpiAccuracy: document.getElementById("kpiAccuracy"),
  kpiOutcomeBreakdown: document.getElementById("kpiOutcomeBreakdown"),
  overviewSkeleton: document.getElementById("overviewSkeleton"),
  overviewEmpty: document.getElementById("overviewEmpty"),
  overviewEmptyTitle: document.getElementById("overviewEmptyTitle"),
  overviewEmptyBody: document.getElementById("overviewEmptyBody"),
  chartFigure: document.getElementById("chartFigure"),
  priceChartSvg: document.getElementById("priceChartSvg"),
  chartSelectedFocus: document.getElementById("chartSelectedFocus"),
  chartSummaryText: document.getElementById("chartSummaryText"),
  toggleChartTableBtn: document.getElementById("toggleChartTableBtn"),
  chartDataTableWrap: document.getElementById("chartDataTableWrap"),
  chartDataTableBody: document.getElementById("chartDataTableBody"),
  predictionsTableBody: document.getElementById("predictionsTableBody"),
  detailPredictionIdBadge: document.getElementById("detailPredictionIdBadge"),
  detailEmpty: document.getElementById("detailEmpty"),
  detailContent: document.getElementById("detailContent"),
  detBarEnd: document.getElementById("detBarEnd"),
  detDecisionAt: document.getElementById("detDecisionAt"),
  detTargetAt: document.getElementById("detTargetAt"),
  detLogicalAsOf: document.getElementById("detLogicalAsOf"),
  detOutcomeStatus: document.getElementById("detOutcomeStatus"),
  detActualReturn: document.getElementById("detActualReturn"),
  detAttributionSpace: document.getElementById("detAttributionSpace"),
  detFactorList: document.getElementById("detFactorList"),
  linPredId: document.getElementById("linPredId"),
  linRunDataset: document.getElementById("linRunDataset"),
  linContract: document.getElementById("linContract"),
  linBundleModel: document.getElementById("linBundleModel"),
  linFeatureHash: document.getElementById("linFeatureHash"),
  linFitEnd: document.getElementById("linFitEnd"),
  linComputeMs: document.getElementById("linComputeMs"),
  linOutcomeReason: document.getElementById("linOutcomeReason"),
  linComputeReason: document.getElementById("linComputeReason"),
  snapshotFeatureTableBody: document.getElementById("snapshotFeatureTableBody"),
  evidenceNotes: document.getElementById("evidenceNotes"),
  evidenceStatusBadge: document.getElementById("evidenceStatusBadge"),
  realMarketGateCard: document.getElementById("realMarketGateCard"),
  realMarketGateHeadline: document.getElementById("realMarketGateHeadline"),
  realMarketGateDetail: document.getElementById("realMarketGateDetail"),
  evBundleId: document.getElementById("evBundleId"),
  evChampion: document.getElementById("evChampion"),
  evSelectionMetric: document.getElementById("evSelectionMetric"),
  evAbstainBand: document.getElementById("evAbstainBand"),
  evFitInfoEnd: document.getElementById("evFitInfoEnd"),
  evHoldoutWindow: document.getElementById("evHoldoutWindow"),
  evidenceReportContent: document.getElementById("evidenceReportContent"),
  evReportBanner: document.getElementById("evReportBanner"),
  evReportSamples: document.getElementById("evReportSamples"),
  evidenceModelTableBody: document.getElementById("evidenceModelTableBody"),
  evComparatorText: document.getElementById("evComparatorText"),
  evidenceFoldsBody: document.getElementById("evidenceFoldsBody"),
  evidenceCalibrationBody: document.getElementById("evidenceCalibrationBody"),
  chartReticleLeft: document.getElementById("chartReticleLeft"),
  chartReticleRight: document.getElementById("chartReticleRight"),
  bpMetricIngest: document.getElementById("bpMetricIngest"),
  bpMetricQuarantine: document.getElementById("bpMetricQuarantine"),
  bpMetricFeatures: document.getElementById("bpMetricFeatures"),
  bpMetricServing: document.getElementById("bpMetricServing"),
  archStageRule: document.getElementById("archStageRule"),
  archStageTitle: document.getElementById("archStageTitle"),
  archStageDetail: document.getElementById("archStageDetail"),
  archStageLiveTrace: document.getElementById("archStageLiveTrace"),
  archStageTable: document.getElementById("archStageTable"),
  archStageMetric: document.getElementById("archStageMetric"),
  dqPassCount: document.getElementById("dqPassCount"),
  dqPassLabel: document.getElementById("dqPassLabel"),
  dqCardFreshness: document.getElementById("dqCardFreshness"),
  dqStatusFreshness: document.getElementById("dqStatusFreshness"),
  dqValFreshness: document.getElementById("dqValFreshness"),
  dqCardVolume: document.getElementById("dqCardVolume"),
  dqStatusVolume: document.getElementById("dqStatusVolume"),
  dqValVolume: document.getElementById("dqValVolume"),
  dqCardSchema: document.getElementById("dqCardSchema"),
  dqStatusSchema: document.getElementById("dqStatusSchema"),
  dqValSchema: document.getElementById("dqValSchema"),
  dqCardCompleteness: document.getElementById("dqCardCompleteness"),
  dqStatusCompleteness: document.getElementById("dqStatusCompleteness"),
  dqValCompleteness: document.getElementById("dqValCompleteness"),
  dqCardUniqueness: document.getElementById("dqCardUniqueness"),
  dqStatusUniqueness: document.getElementById("dqStatusUniqueness"),
  dqValUniqueness: document.getElementById("dqValUniqueness"),
  dqCardValidity: document.getElementById("dqCardValidity"),
  dqStatusValidity: document.getElementById("dqStatusValidity"),
  dqValValidity: document.getElementById("dqValValidity"),
  dqQuarantineCount: document.getElementById("dqQuarantineCount"),
  dqExpiredCount: document.getElementById("dqExpiredCount"),
  dqPostFitStatus: document.getElementById("dqPostFitStatus"),
  dqContractStatus: document.getElementById("dqContractStatus"),
};

function clearNode(node) {
  while (node.firstChild) {
    node.removeChild(node.firstChild);
  }
}

function makeEl(tag, className, text) {
  const el = document.createElement(tag);
  if (className) el.className = className;
  if (text !== undefined && text !== null) el.textContent = String(text);
  return el;
}

function makeSvg(tag, attrs = {}) {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    el.setAttribute(k, String(v));
  }
  return el;
}

function formatUtc(isoValue) {
  if (!isoValue) return "--";
  const d = new Date(isoValue);
  if (Number.isNaN(d.getTime())) return String(isoValue);
  return d.toISOString().replace(".000Z", "Z");
}

function formatShortTime(isoValue) {
  if (!isoValue) return "--";
  const d = new Date(isoValue);
  if (Number.isNaN(d.getTime())) return String(isoValue);
  return d.toISOString().slice(11, 19) + "Z";
}

function fmtNum(val, digits = 4) {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return "--";
  return Number(val).toFixed(digits);
}

function fmtPct(val, digits = 1) {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return "--";
  return `${(Number(val) * 100).toFixed(digits)}%`;
}

function signalBadgeClass(signal) {
  if (signal === "UP") return "badge badge-up";
  if (signal === "NOT_UP") return "badge badge-not-up";
  if (signal === "NO_SIGNAL") return "badge badge-warn";
  return "badge badge-neutral";
}

function outcomeBadgeClass(status) {
  if (status === "realized") return "badge badge-up";
  if (status === "pending") return "badge badge-neutral";
  if (status === "expired") return "badge badge-not-up";
  return "badge badge-warn";
}

const snapshotPromise = fetch(new URL("../snapshot.json", import.meta.url)).then((response) => {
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

function getSelectedRun() {
  return state.runs.find((r) => r.run_id === state.selectedRunId) || null;
}

function getEffectiveBars() {
  if (!state.barsChrono.length) return [];
  const end = Math.min(state.barsChrono.length, Math.max(1, state.scrubIndex + 1));
  return state.barsChrono.slice(0, end);
}

function getEffectivePredictions(visibleBars) {
  if (!visibleBars.length) return [];
  const cutoffIso = visibleBars[visibleBars.length - 1].bar_end;
  const cutoffMs = Date.parse(cutoffIso);
  return state.predictionsChrono.filter((p) => Date.parse(p.bar_end) <= cutoffMs);
}

function renderTopProvenance() {
  const run = getSelectedRun();
  const evidence = state.evidence;
  const readiness = state.readiness;

  const isPreview = state.previewMode !== "live";
  const manifest = evidence?.active_bundle_manifest || null;
  const contractId = manifest?.contract_id || "mp_1m_5m_price_v1";
  const contractVersion = manifest?.contract_version || "1.0.0";
  dom.contractHeaderText.textContent = `Contract: ${contractId} v${contractVersion} (1m UTC bars, +5m horizon)`;

  if (run) {
    dom.datasetModeBadge.textContent = `${run.mode.toUpperCase()} (${run.provenance})`;
    dom.datasetModeBadge.className =
      run.mode === "live" ? "badge badge-up" : "badge badge-neutral";
    dom.logicalClockValue.textContent = formatUtc(run.logical_as_of);
    dom.datasetEndValue.textContent = formatUtc(run.dataset_end_at);
  } else {
    dom.datasetModeBadge.textContent = isPreview ? `PREVIEW (${state.previewMode})` : "No Run Loaded";
    dom.datasetModeBadge.className = "badge badge-neutral";
    dom.logicalClockValue.textContent = "Pending";
    dom.datasetEndValue.textContent = "Pending";
  }

  const realValidated = Boolean(evidence?.real_market_validated);
  if (realValidated) {
    dom.realMarketGateBadge.textContent = "Real Market: Validated";
    dom.realMarketGateBadge.className = "badge badge-up";
    dom.syntheticBanner.hidden = true;
  } else {
    dom.realMarketGateBadge.textContent = "Real Market: Unavailable";
    dom.realMarketGateBadge.className = "badge badge-warn";
    dom.syntheticBanner.hidden = false;
    dom.syntheticBannerTitle.textContent = document.body.dataset.demoMode === "static" ? "Recorded synthetic replay" : "Synthetic / Smoke Evidence Only:";
    dom.syntheticBannerBody.textContent = document.body.dataset.demoMode === "static"
      ? "Explore recorded decisions and inputs. Fixture scores demonstrate pipeline behavior, not trading performance."
      : evidence?.notes ||
      "Real-market ~60-session evaluation has not been run yet; fixture metrics verify engineering correctness only.";
  }

  if (state.previewMode === "model_unavailable") {
    dom.readinessBadge.textContent = "Degraded (503 Preview)";
    dom.readinessBadge.className = "badge badge-not-up";
  } else if (readiness) {
    if (readiness.status === "ready") {
      dom.readinessBadge.textContent = "Recorded snapshot";
      dom.readinessBadge.className = "badge badge-up";
    } else {
      const reasons = (readiness.reasons || []).join(", ") || "unready";
      dom.readinessBadge.textContent = `Degraded (${reasons})`;
      dom.readinessBadge.className = "badge badge-not-up";
    }
  } else {
    dom.readinessBadge.textContent = "Unavailable";
    dom.readinessBadge.className = "badge badge-not-up";
  }
}

function renderRunAndTickerControls() {
  const currentRunId = state.selectedRunId;
  clearNode(dom.runSelect);
  if (!state.runs.length) {
    const opt = makeEl("option", "", "No runs recorded");
    opt.value = "";
    dom.runSelect.appendChild(opt);
    dom.runSelect.disabled = true;
  } else {
    dom.runSelect.disabled = false;
    for (const r of state.runs) {
      const opt = makeEl(
        "option",
        "",
        `${r.run_id} (${r.dataset_id}, ${r.mode}, ${r.predictions_written} preds)`
      );
      opt.value = r.run_id;
      if (r.run_id === currentRunId) opt.selected = true;
      dom.runSelect.appendChild(opt);
    }
  }

  const currentTicker = state.selectedTicker;
  clearNode(dom.tickerSelect);
  if (!state.tickers.length) {
    const opt = makeEl("option", "", "No tickers");
    opt.value = "";
    dom.tickerSelect.appendChild(opt);
    dom.tickerSelect.disabled = true;
  } else {
    dom.tickerSelect.disabled = false;
    for (const t of state.tickers) {
      const opt = makeEl("option", "", t);
      opt.value = t;
      if (t === currentTicker) opt.selected = true;
      dom.tickerSelect.appendChild(opt);
    }
  }

  const maxIdx = Math.max(0, state.barsChrono.length - 1);
  dom.timelineSlider.max = String(maxIdx);
  dom.timelineSlider.value = String(Math.min(state.scrubIndex, maxIdx));
  const disabledPlayback = state.barsChrono.length <= 1 || state.previewMode !== "live";
  dom.timelineSlider.disabled = disabledPlayback;
  dom.stepBackBtn.disabled = disabledPlayback || state.scrubIndex <= 0;
  dom.stepForwardBtn.disabled = disabledPlayback || state.scrubIndex >= maxIdx;
  dom.playPauseBtn.disabled = disabledPlayback;
  dom.playPauseBtn.textContent = state.playing ? "Pause" : "Play";

  const visibleBars = getEffectiveBars();
  dom.playbackTimestampLabel.textContent = visibleBars.length
    ? `${formatShortTime(visibleBars[visibleBars.length - 1].bar_end)} (${visibleBars.length}/${state.barsChrono.length} bars)`
    : "Pending";

  if (dom.statePreviewSelect && dom.statePreviewSelect.value !== state.previewMode) {
    dom.statePreviewSelect.value = state.previewMode;
  }

  document.querySelectorAll("[data-demo-step]").forEach((btn) => {
    const step = btn.getAttribute("data-demo-step");
    btn.setAttribute("aria-pressed", step === state.activeDemoStep ? "true" : "false");
  });
}

function renderAlertBanner() {
  const mode = state.previewMode;
  if (mode === "error") {
    dom.globalAlertBanner.hidden = false;
    dom.globalAlertBanner.className = "alert-banner is-error";
    dom.globalAlertTitle.textContent = "API Read Failure (Simulated Preview)";
    dom.globalAlertMessage.textContent =
      "Could not fetch run or outcome data from the read API. Internal details are hidden; verify PostgreSQL and API health then retry.";
    return;
  }
  if (mode === "model_unavailable") {
    dom.globalAlertBanner.hidden = false;
    dom.globalAlertBanner.className = "alert-banner is-error";
    dom.globalAlertTitle.textContent = "Prediction Readiness Degraded (HTTP 503 Preview)";
    dom.globalAlertMessage.textContent =
      "Verified model bundle is missing or failed contract check. Existing finalized bars and prior evidence remain readable.";
    return;
  }
  if (mode === "stale") {
    dom.globalAlertBanner.hidden = false;
    dom.globalAlertBanner.className = "alert-banner";
    dom.globalAlertTitle.textContent = "Stale Input / Expired Backlog Warning (Preview)";
    dom.globalAlertMessage.textContent =
      "Bar arrival fell past +5m horizon maturity before worker evaluation; late snapshots are marked expired and excluded from timely accuracy.";
    return;
  }

  if (state.lastError) {
    dom.globalAlertBanner.hidden = false;
    dom.globalAlertBanner.className = "alert-banner is-error";
    dom.globalAlertTitle.textContent = "Read API Request Failed";
    dom.globalAlertMessage.textContent = state.lastError;
    return;
  }

  if (state.readiness && state.readiness.status !== "ready") {
    const reasons = (state.readiness.reasons || []).join(", ") || "dependencies not ready";
    dom.globalAlertBanner.hidden = false;
    dom.globalAlertBanner.className = "alert-banner";
    dom.globalAlertTitle.textContent = "System Readiness Degraded (HTTP 503)";
    dom.globalAlertMessage.textContent = `Readiness check reported: ${reasons}. Liveness remains active and finalized read-only artifacts remain inspectable.`;
    return;
  }

  dom.globalAlertBanner.hidden = true;
}

function renderOverview() {
  const mode = state.previewMode;
  dom.overviewSkeleton.hidden = mode !== "loading";

  if (mode === "loading") {
    dom.chartFigure.hidden = true;
    dom.overviewEmpty.hidden = true;
    dom.inputFreshnessBadge.textContent = "Freshness: Loading…";
    dom.inputFreshnessBadge.className = "badge badge-neutral";
    dom.postFitBadge.textContent = "Window Check: Loading…";
    return;
  }

  const visibleBars = mode === "empty" || mode === "error" ? [] : getEffectiveBars();
  const visiblePreds = mode === "empty" || mode === "error" ? [] : getEffectivePredictions(visibleBars);
  const run = getSelectedRun();

  const servesPostFit = state.runDetail?.serves_post_fit_window;
  if (servesPostFit === true) {
    dom.postFitBadge.textContent = "Post-Fit Window: Valid (Holdout)";
    dom.postFitBadge.className = "badge badge-up";
  } else if (servesPostFit === false) {
    dom.postFitBadge.textContent = "In-Sample Warning (Before Fit End)";
    dom.postFitBadge.className = "badge badge-warn";
  } else {
    dom.postFitBadge.textContent = "Window Check: Pending";
    dom.postFitBadge.className = "badge badge-neutral";
  }

  if (mode === "stale" || (run && run.expired_backlog_count > 0)) {
    const expCount = mode === "stale" ? 3 : run?.expired_backlog_count || 0;
    dom.inputFreshnessBadge.textContent = `Stale / Expired Backlog: ${expCount}`;
    dom.inputFreshnessBadge.className = "badge badge-not-up";
  } else if (!visibleBars.length) {
    dom.inputFreshnessBadge.textContent = "Freshness: No Bars";
    dom.inputFreshnessBadge.className = "badge badge-warn";
  } else {
    dom.inputFreshnessBadge.textContent = `Freshness: Canonical (${formatShortTime(visibleBars[visibleBars.length - 1].bar_end)})`;
    dom.inputFreshnessBadge.className = "badge badge-up";
  }

  if (!visibleBars.length) {
    dom.chartFigure.hidden = true;
    dom.overviewEmpty.hidden = false;
    dom.overviewEmptyTitle.textContent =
      mode === "error" ? "Bars Unavailable Due to Read Error" : "No Finalized Bars or Predictions Available";
    dom.overviewEmptyBody.textContent =
      mode === "error"
        ? "Retry once the API and PostgreSQL database respond to /api/v1/health/ready."
        : "Run the replay producer, consumer, and single prediction worker (or select another run/ticker) to inspect canonical 1m bars.";

    dom.kpiSignal.textContent = "None";
    dom.kpiSignal.className = "metric-value";
    dom.kpiSignalSub.textContent = "Waiting for scored bars";
    dom.kpiProbUp.textContent = "--";
    dom.kpiProbNotUp.textContent = "P(NOT_UP): --";
    dom.kpiCoverage.textContent = "--";
    dom.kpiAbstainCount.textContent = "NO_SIGNAL abstained: 0";
    dom.kpiAccuracy.textContent = "--";
    dom.kpiOutcomeBreakdown.textContent = "Realized 0, Pending 0, Unavail 0, Exp 0";
    return;
  }

  dom.overviewEmpty.hidden = true;
  dom.chartFigure.hidden = false;

  const latestPred = visiblePreds.find((prediction) => prediction.prediction_id === state.selectedPredictionId) || (visiblePreds.length ? visiblePreds[visiblePreds.length - 1] : null);
  if (latestPred) {
    dom.kpiSignal.textContent = `${latestPred.signal_label} (${latestPred.confidence_tier})`;
    dom.kpiSignal.className = "metric-value";
    dom.kpiSignalSub.textContent =
      latestPred.signal_label === "NO_SIGNAL"
        ? `Abstained near 0.50; binary class: ${latestPred.predicted_direction}`
        : `Target class: ${latestPred.predicted_direction}, outcome: ${latestPred.outcome_status}`;
    dom.kpiProbUp.textContent = fmtPct(latestPred.probability_up, 2);
    dom.kpiProbNotUp.textContent = `P(NOT_UP): ${fmtPct(latestPred.probability_not_up, 2)}`;
  } else {
    dom.kpiSignal.textContent = mode === "model_unavailable" ? "UNAVAILABLE" : "Bars Only (0 Preds)";
    dom.kpiSignalSub.textContent =
      mode === "model_unavailable"
        ? "Model bundle missing; finalized bars remain readable"
        : state.predictionsChrono.length === 0
        ? `No scored predictions stored for ${state.selectedTicker || "ticker"} in this smoke run`
        : "Warm-up requires 20 contiguous 1m bars before scoring";
    dom.kpiProbUp.textContent = "--";
    dom.kpiProbNotUp.textContent = "P(NOT_UP): --";
  }

  const totalP = visiblePreds.length;
  const noSig = visiblePreds.filter((p) => p.signal_label === "NO_SIGNAL").length;
  const signaledP = totalP - noSig;
  const realized = visiblePreds.filter((p) => p.outcome_status === "realized").length;
  const pending = visiblePreds.filter((p) => p.outcome_status === "pending").length;
  const unavail = visiblePreds.filter((p) => p.outcome_status === "unavailable").length;
  const expired = visiblePreds.filter((p) => p.outcome_status === "expired").length;
  const timelySignaledRealized = visiblePreds.filter(
    (p) =>
      p.outcome_status === "realized" &&
      p.timeliness_status === "timely" &&
      (p.signal_label === "UP" || p.signal_label === "NOT_UP")
  );
  const timelyCorrect = timelySignaledRealized.filter((p) => p.was_correct === true).length;

  dom.kpiCoverage.textContent = totalP > 0 ? `${fmtPct(signaledP / totalP, 1)} (${signaledP}/${totalP})` : "--";
  dom.kpiAbstainCount.textContent = `NO_SIGNAL abstained: ${noSig}`;
  dom.kpiAccuracy.textContent =
    timelySignaledRealized.length > 0
      ? `${fmtPct(timelyCorrect / timelySignaledRealized.length, 1)} (${timelyCorrect}/${timelySignaledRealized.length})`
      : "Pending maturity";
  dom.kpiOutcomeBreakdown.textContent = `Realized ${realized}, Pending ${pending}, Unavail ${unavail}, Exp ${expired}`;

  renderPriceChart(visibleBars, visiblePreds);
  renderChartDataTable(visibleBars, visiblePreds);
}

function renderPriceChart(bars, preds) {
  const svg = dom.priceChartSvg;
  clearNode(svg);

  const width = 960;
  const height = 240;
  const padL = 62;
  const padR = 54;
  const padT = 26;
  const padB = 30;
  const plotW = width - padL - padR;
  const plotH = height - padT - padB;

  const prices = bars.flatMap((b) => [Number(b.high), Number(b.low), Number(b.close)]);
  let minP = Math.min(...prices);
  let maxP = Math.max(...prices);
  if (maxP - minP < 1e-6) {
    minP -= 0.5;
    maxP += 0.5;
  } else {
    const margin = (maxP - minP) * 0.12;
    minP -= margin;
    maxP += margin;
  }

  const firstMs = Date.parse(bars[0].bar_end);
  const lastBarMs = Date.parse(bars[bars.length - 1].bar_end);
  const selectedPred = preds.find((p) => p.prediction_id === state.selectedPredictionId) || null;
  let axisMaxMs = lastBarMs;
  if (selectedPred && selectedPred.target_at) {
    const tgtMs = Date.parse(selectedPred.target_at);
    if (!Number.isNaN(tgtMs) && tgtMs > lastBarMs) {
      axisMaxMs = Math.min(tgtMs, lastBarMs + 10 * 60 * 1000);
    }
  }
  const timeSpanMs = Math.max(60 * 1000, axisMaxMs - firstMs);
  const xAtMs = (ms) => padL + ((ms - firstMs) / timeSpanMs) * plotW;
  const xAtBar = (b, idx) =>
    bars.length === 1 && axisMaxMs === firstMs ? padL + plotW / 2 : xAtMs(Date.parse(b.bar_end));
  const yAt = (price) => padT + ((maxP - price) / (maxP - minP)) * plotH;

  // Horizontal gridlines & left Y price scale
  for (let i = 0; i <= 4; i++) {
    const frac = i / 4;
    const y = padT + frac * plotH;
    const pVal = maxP - frac * (maxP - minP);
    svg.appendChild(
      makeSvg("line", {
        x1: padL,
        y1: y.toFixed(1),
        x2: width - padR,
        y2: y.toFixed(1),
        stroke: "#d0cabe",
        "stroke-width": 1,
      })
    );
    const lbl = makeSvg("text", {
      x: padL - 8,
      y: (y + 4).toFixed(1),
      "text-anchor": "end",
      fill: "#59534b",
      "font-size": 12,
      "font-family": "ui-monospace, monospace",
    });
    lbl.textContent = pVal.toFixed(2);
    svg.appendChild(lbl);
  }

  // Forward pending horizon shading if X-axis extends past last finalized bar
  if (axisMaxMs > lastBarMs) {
    const xLast = xAtMs(lastBarMs);
    svg.appendChild(
      makeSvg("rect", {
        x: xLast.toFixed(1),
        y: padT,
        width: Math.max(2, padL + plotW - xLast).toFixed(1),
        height: plotH,
        fill: "#e3ded2",
        opacity: "0.65",
      })
    );
  }

  // Highlight selected +5m horizon proof window and entry reference line
  const barByIso = new Map(bars.map((b) => [formatUtc(b.bar_end), b]));
  if (selectedPred) {
    const decBar = barByIso.get(formatUtc(selectedPred.bar_end)) || null;
    const decMs = Date.parse(selectedPred.bar_end);
    const tgtMs = Date.parse(selectedPred.target_at);
    if (!Number.isNaN(decMs) && !Number.isNaN(tgtMs)) {
      const dx = xAtMs(decMs);
      const tx = Math.min(width - padR, xAtMs(tgtMs));
      const boxFill =
        selectedPred.signal_label === "UP"
          ? "#1b5e3f"
          : selectedPred.signal_label === "NOT_UP"
          ? "#a52f22"
          : "#7c4d12";

      svg.appendChild(
        makeSvg("rect", {
          x: Math.min(dx, tx).toFixed(1),
          y: padT,
          width: Math.max(4, Math.abs(tx - dx)).toFixed(1),
          height: plotH,
          fill: boxFill,
          opacity: "0.10",
        })
      );

      svg.appendChild(
        makeSvg("line", {
          x1: dx.toFixed(1),
          y1: padT,
          x2: dx.toFixed(1),
          y2: height - padB,
          stroke: "#25241f",
          "stroke-width": 1.4,
          "stroke-dasharray": "4 3",
        })
      );

      svg.appendChild(
        makeSvg("line", {
          x1: tx.toFixed(1),
          y1: padT,
          x2: tx.toFixed(1),
          y2: height - padB,
          stroke: boxFill,
          "stroke-width": 1.3,
          "stroke-dasharray": "2 3",
        })
      );

      if (decBar) {
        const decY = yAt(Number(decBar.close));
        svg.appendChild(
          makeSvg("line", {
            x1: dx.toFixed(1),
            y1: decY.toFixed(1),
            x2: tx.toFixed(1),
            y2: decY.toFixed(1),
            stroke: boxFill,
            "stroke-width": 1.25,
            "stroke-dasharray": "5 3",
          })
        );

        const tgtBar = barByIso.get(formatUtc(selectedPred.target_at)) || null;
        if (tgtBar) {
          const tgtY = yAt(Number(tgtBar.close));
          svg.appendChild(
            makeSvg("line", {
              x1: tx.toFixed(1),
              y1: decY.toFixed(1),
              x2: tx.toFixed(1),
              y2: tgtY.toFixed(1),
              stroke: boxFill,
              "stroke-width": 2,
            })
          );
          svg.appendChild(
            makeSvg("circle", {
              cx: tx.toFixed(1),
              cy: tgtY.toFixed(1),
              r: 3.5,
              fill: "#eeeae1",
              stroke: boxFill,
              "stroke-width": 2,
            })
          );
        }
      }

      const tagText =
        selectedPred.outcome_status === "realized" && selectedPred.return_5m !== null
          ? `+5m: ${selectedPred.actual_direction} (${fmtPct(selectedPred.return_5m, 2)})`
          : `+5m Horizon (${formatShortTime(selectedPred.target_at)})`;
      const pillW = Math.min(200, Math.max(125, tagText.length * 7.2));
      const pillX = Math.max(padL + 4, Math.min(width - padR - pillW - 4, (dx + tx) / 2 - pillW / 2));
      svg.appendChild(
        makeSvg("rect", {
          x: pillX.toFixed(1),
          y: (padT + 4).toFixed(1),
          width: pillW.toFixed(1),
          height: 20,
          rx: 2,
          fill: "#f5f2eb",
          stroke: boxFill,
          "stroke-width": 1,
        })
      );
      const pillLbl = makeSvg("text", {
        x: (pillX + pillW / 2).toFixed(1),
        y: (padT + 17.5).toFixed(1),
        "text-anchor": "middle",
        fill: boxFill,
        "font-size": 11,
        "font-weight": "700",
        "font-family": "ui-monospace, monospace",
      });
      pillLbl.textContent = tagText;
      svg.appendChild(pillLbl);
    }
  }

  // Subtle close price area fill
  if (bars.length > 1) {
    const baseY = (height - padB).toFixed(1);
    const areaPts = [
      `${xAtBar(bars[0], 0).toFixed(1)},${baseY}`,
      ...bars.map((b, i) => `${xAtBar(b, i).toFixed(1)},${yAt(Number(b.close)).toFixed(1)}`),
      `${xAtBar(bars[bars.length - 1], bars.length - 1).toFixed(1)},${baseY}`,
    ].join(" ");
    svg.appendChild(
      makeSvg("polygon", {
        points: areaPts,
        fill: "#25241f",
        opacity: "0.05",
      })
    );
  }

  // High-low wicks per bar
  bars.forEach((b, i) => {
    const x = xAtBar(b, i);
    svg.appendChild(
      makeSvg("line", {
        x1: x.toFixed(1),
        y1: yAt(Number(b.high)).toFixed(1),
        x2: x.toFixed(1),
        y2: yAt(Number(b.low)).toFixed(1),
        stroke: "#b5afa2",
        "stroke-width": 1.4,
      })
    );
  });

  // Close polyline
  const polyPoints = bars
    .map((b, i) => `${xAtBar(b, i).toFixed(1)},${yAt(Number(b.close)).toFixed(1)}`)
    .join(" ");
  svg.appendChild(
    makeSvg("polyline", {
      points: polyPoints,
      fill: "none",
      stroke: "#25241f",
      "stroke-width": 2.2,
      "stroke-linejoin": "round",
    })
  );

  // Latest finalized price callout on right edge
  const lastB = bars[bars.length - 1];
  const lastCloseVal = Number(lastB.close);
  const lastY = yAt(lastCloseVal);
  svg.appendChild(
    makeSvg("rect", {
      x: (width - padR + 4).toFixed(1),
      y: (lastY - 9).toFixed(1),
      width: 48,
      height: 18,
      rx: 2,
      fill: "#25241f",
    })
  );
  const lastLbl = makeSvg("text", {
    x: (width - padR + 28).toFixed(1),
    y: (lastY + 3.5).toFixed(1),
    "text-anchor": "middle",
    fill: "#eeeae1",
    "font-size": 11,
    "font-weight": "700",
    "font-family": "ui-monospace, monospace",
  });
  lastLbl.textContent = lastCloseVal.toFixed(2);
  svg.appendChild(lastLbl);

  // Interactive prediction markers
  const predByIso = new Map(preds.map((p) => [formatUtc(p.bar_end), p]));
  bars.forEach((b, i) => {
    const p = predByIso.get(formatUtc(b.bar_end));
    if (!p) return;
    const cx = xAtBar(b, i);
    const cy = yAt(Number(b.close));
    let color = "#7c4d12";
    let fillColor = "#eeeae1";
    if (p.signal_label === "UP") {
      color = "#1b5e3f";
      fillColor = "#1b5e3f";
    } else if (p.signal_label === "NOT_UP") {
      color = "#a52f22";
      fillColor = "#a52f22";
    }
    const isSel = p.prediction_id === state.selectedPredictionId;
    if (isSel) {
      svg.appendChild(
        makeSvg("circle", {
          cx: cx.toFixed(1),
          cy: cy.toFixed(1),
          r: 10.5,
          fill: "none",
          stroke: color,
          "stroke-width": 1.4,
          "stroke-dasharray": "2.5 2",
        })
      );
    }
    const circle = makeSvg("circle", {
      cx: cx.toFixed(1),
      cy: cy.toFixed(1),
      r: isSel ? 6.5 : 4.8,
      fill: fillColor,
      stroke: isSel ? "#25241f" : color === "#7c4d12" ? "#7c4d12" : "#eeeae1",
      "stroke-width": isSel ? 2.2 : color === "#7c4d12" ? 2.2 : 1.5,
      class: "chart-marker",
      tabindex: "0",
      role: "button",
      "aria-label": `Inspect ${p.signal_label} prediction at ${formatUtc(p.bar_end)}`,
    });
    circle.addEventListener("click", () => selectPrediction(p.prediction_id));
    circle.addEventListener("keydown", (ev) => {
      if (ev.key === "Enter" || ev.key === " ") {
        ev.preventDefault();
        selectPrediction(p.prediction_id);
      }
    });
    svg.appendChild(circle);
  });

  // X-axis first, middle, last bar UTC timestamps
  const xTickIndices =
    bars.length <= 2 ? [0, bars.length - 1] : [0, Math.floor((bars.length - 1) / 2), bars.length - 1];
  for (const idx of new Set(xTickIndices)) {
    const lbl = makeSvg("text", {
      x: xAtBar(bars[idx], idx).toFixed(1),
      y: height - 9,
      "text-anchor": idx === 0 ? "start" : idx === bars.length - 1 && axisMaxMs === lastBarMs ? "end" : "middle",
      fill: "#59534b",
      "font-size": 12,
      "font-family": "ui-monospace, monospace",
    });
    lbl.textContent = formatShortTime(bars[idx].bar_end);
    svg.appendChild(lbl);
  }
  if (axisMaxMs > lastBarMs && selectedPred) {
    const tgtTick = makeSvg("text", {
      x: Math.min(width - padR, xAtMs(axisMaxMs)).toFixed(1),
      y: height - 9,
      "text-anchor": "end",
      fill: "#a52f22",
      "font-size": 12,
      "font-family": "ui-monospace, monospace",
    });
    tgtTick.textContent = `${formatShortTime(selectedPred.target_at)} (+5m)`;
    svg.appendChild(tgtTick);
  }

  const firstClose = Number(bars[0].close);
  const deltaPct = firstClose > 0 ? ((lastCloseVal - firstClose) / firstClose) * 100 : 0;
  if (dom.chartReticleLeft) {
    dom.chartReticleLeft.textContent = `FIELD · ${state.selectedTicker || "EQUITY"} · +5M HORIZON`;
  }
  if (dom.chartReticleRight) {
    dom.chartReticleRight.textContent = `CLOSE ${lastCloseVal.toFixed(2)} (${deltaPct >= 0 ? "+" : ""}${deltaPct.toFixed(2)}%) · ${preds.length} SIGNALS`;
  }
  if (dom.chartSelectedFocus) {
    if (selectedPred) {
      const decBarMatch = barByIso.get(formatUtc(selectedPred.bar_end));
      const decCloseStr = decBarMatch ? ` @ ${Number(decBarMatch.close).toFixed(2)}` : "";
      const outText =
        selectedPred.outcome_status === "realized" && selectedPred.return_5m !== null
          ? `Realized ${selectedPred.actual_direction} (${fmtPct(selectedPred.return_5m, 3)})`
          : `${selectedPred.outcome_status} (${selectedPred.outcome_reason || "awaiting +5m bar"})`;
      dom.chartSelectedFocus.textContent = `Locked ${formatShortTime(selectedPred.bar_end)}${decCloseStr} -> +5m ${formatShortTime(
        selectedPred.target_at
      )} | ${selectedPred.signal_label} P(UP)=${fmtPct(selectedPred.probability_up, 1)} | ${outText}`;
    } else {
      dom.chartSelectedFocus.textContent =
        preds.length > 0
          ? "Click any forecast marker to lock onto its +5m horizon window."
          : `No forecast predictions scored for ${state.selectedTicker || "this ticker"} inside current window.`;
    }
  }
  dom.chartSummaryText.textContent = `${state.selectedTicker || "Ticker"}: ${bars.length} finalized 1m UTC bars from ${formatUtc(
    bars[0].bar_end
  )} to ${formatUtc(bars[bars.length - 1].bar_end)}. Close moved from ${firstClose.toFixed(
    2
  )} to ${lastCloseVal.toFixed(2)} (${deltaPct >= 0 ? "+" : ""}${deltaPct.toFixed(
    2
  )}%), with ${preds.length} immutable prediction markers shown.`;
}

function renderChartDataTable(bars, preds) {
  clearNode(dom.chartDataTableBody);
  const predMap = new Map(preds.map((p) => [formatUtc(p.bar_end), p]));
  const recentFirst = [...bars].reverse().slice(0, 60);
  for (const b of recentFirst) {
    const tr = document.createElement("tr");
    const p = predMap.get(formatUtc(b.bar_end));
    tr.appendChild(makeEl("td", "mono", formatUtc(b.bar_end)));
    tr.appendChild(makeEl("td", "mono", fmtNum(b.open, 2)));
    tr.appendChild(makeEl("td", "mono", fmtNum(b.high, 2)));
    tr.appendChild(makeEl("td", "mono", fmtNum(b.low, 2)));
    tr.appendChild(makeEl("td", "mono", fmtNum(b.close, 2)));
    tr.appendChild(makeEl("td", "mono", String(b.volume)));
    tr.appendChild(makeEl("td", "mono", p ? `${p.signal_label} (${fmtPct(p.probability_up, 1)})` : "--"));
    dom.chartDataTableBody.appendChild(tr);
  }
}

async function selectPrediction(predictionId) {
  state.selectedPredictionId = predictionId;
  renderPredictionsArea();
  renderOverview();
  renderArchitectureAndDq();

  if (!predictionId) return;
  if (!state.predictionDetailsById.has(predictionId)) {
    const res = await fetchJson(`/api/v1/predictions/${encodeURIComponent(predictionId)}`);
    if (res.ok && res.payload) {
      state.predictionDetailsById.set(predictionId, res.payload);
      renderPredictionsArea();
      renderArchitectureAndDq();
      renderArchitectureAndDq();
    }
  }
}

function renderPredictionsArea() {
  const mode = state.previewMode;
  const visibleBars = mode === "empty" || mode === "error" || mode === "loading" ? [] : getEffectiveBars();
  const visiblePreds = getEffectivePredictions(visibleBars);

  if (
    !state.selectedPredictionId ||
    !visiblePreds.some((p) => p.prediction_id === state.selectedPredictionId)
  ) {
    const latestRealized = [...visiblePreds].reverse().find((p) => p.outcome_status === "realized");
    state.selectedPredictionId = latestRealized
      ? latestRealized.prediction_id
      : visiblePreds.length
      ? visiblePreds[visiblePreds.length - 1].prediction_id
      : null;
  }

  clearNode(dom.predictionsTableBody);
  const descPreds = [...visiblePreds].reverse();
  if (!descPreds.length) {
    const tr = document.createElement("tr");
    const msg =
      state.predictionsChrono.length === 0 && state.selectedTicker
        ? `No scored predictions for ${state.selectedTicker} in this smoke dataset. Switch to MSFT or scrub another run to inspect predictions.`
        : "No predictions recorded inside current timeline window.";
    const td = makeEl("td", "", msg);
    td.colSpan = 6;
    tr.appendChild(td);
    dom.predictionsTableBody.appendChild(tr);
  } else {
    for (const p of descPreds) {
      const tr = document.createElement("tr");
      tr.className = "pred-row";
      tr.tabIndex = 0;
      const isSelected = p.prediction_id === state.selectedPredictionId;
      tr.setAttribute("aria-selected", isSelected ? "true" : "false");

      tr.appendChild(makeEl("td", "mono", formatShortTime(p.bar_end)));

      const sigTd = document.createElement("td");
      sigTd.appendChild(makeEl("span", signalBadgeClass(p.signal_label), p.signal_label));
      tr.appendChild(sigTd);

      tr.appendChild(makeEl("td", "mono", fmtPct(p.probability_up, 1)));
      tr.appendChild(makeEl("td", "mono", p.timeliness_status));

      const outTd = document.createElement("td");
      const outLabel = p.actual_direction ? `${p.outcome_status}: ${p.actual_direction}` : p.outcome_status;
      outTd.appendChild(makeEl("span", outcomeBadgeClass(p.outcome_status), outLabel));
      tr.appendChild(outTd);

      tr.appendChild(
        makeEl("td", "mono", p.return_5m !== null && p.return_5m !== undefined ? fmtPct(p.return_5m, 3) : "--")
      );

      tr.addEventListener("click", () => selectPrediction(p.prediction_id));
      tr.addEventListener("keydown", (ev) => {
        if (ev.key === "Enter" || ev.key === " ") {
          ev.preventDefault();
          selectPrediction(p.prediction_id);
        }
      });

      dom.predictionsTableBody.appendChild(tr);
    }
  }

  const active = visiblePreds.find((p) => p.prediction_id === state.selectedPredictionId) || null;
  if (!active) {
    dom.detailPredictionIdBadge.textContent = "Prediction: None";
    dom.detailEmpty.hidden = false;
    dom.detailContent.hidden = true;
    dom.linPredId.textContent = "None selected";
    dom.linRunDataset.textContent = "None";
    dom.linContract.textContent = "None";
    dom.linBundleModel.textContent = "None";
    dom.linFeatureHash.textContent = "None";
    dom.linFitEnd.textContent = "None";
    if (dom.linComputeReason) dom.linComputeReason.textContent = "None";
    dom.linComputeMs.textContent = "None";
    dom.linOutcomeReason.textContent = "None";
    return;
  }

  dom.detailEmpty.hidden = true;
  dom.detailContent.hidden = false;
  dom.detailPredictionIdBadge.textContent = `Prediction: ${active.prediction_id.slice(0, 8)}…`;

  dom.detBarEnd.textContent = formatUtc(active.bar_end);
  dom.detDecisionAt.textContent = formatUtc(active.decision_at);
  dom.detTargetAt.textContent = formatUtc(active.target_at);
  dom.detLogicalAsOf.textContent = formatUtc(active.logical_as_of);

  clearNode(dom.detOutcomeStatus);
  dom.detOutcomeStatus.appendChild(
    makeEl("span", outcomeBadgeClass(active.outcome_status), active.outcome_status.toUpperCase())
  );
  dom.detActualReturn.textContent =
    active.actual_direction !== null && active.return_5m !== null
      ? `${active.actual_direction} (${fmtPct(active.return_5m, 3)})`
      : active.outcome_reason || "pending";

  dom.detAttributionSpace.textContent = active.attribution_space;
  clearNode(dom.detFactorList);
  const factors = active.factors || [];
  if (!factors.length) {
    dom.detFactorList.appendChild(
      makeEl("li", "methodology-note", "No feature contributions stored (constant baseline or abstained baseline).")
    );
  } else {
    const maxAbs = Math.max(...factors.map((f) => Math.abs(Number(f.shap_value || 0))), 1e-6);
    for (const f of factors) {
      const li = document.createElement("li");
      li.className = "factor-item";
      li.appendChild(makeEl("span", "mono", f.feature));
      const track = makeEl("div", "factor-bar-track");
      const val = Number(f.shap_value || 0);
      const fill = makeEl("div", `factor-bar-fill ${val >= 0 ? "factor-bar-pos" : "factor-bar-neg"}`);
      fill.style.width = `${Math.min(100, Math.max(4, (Math.abs(val) / maxAbs) * 100)).toFixed(1)}%`;
      track.appendChild(fill);
      li.appendChild(track);
      li.appendChild(makeEl("span", "mono", `${val >= 0 ? "+" : ""}${val.toFixed(4)} (${f.direction})`));
      dom.detFactorList.appendChild(li);
    }
  }

  const detail = state.predictionDetailsById.get(active.prediction_id) || null;
  dom.linPredId.textContent = active.prediction_id;
  dom.linRunDataset.textContent = `${active.run_id || "--"}, ${active.dataset_id} (${active.run_mode})`;
  dom.linContract.textContent = `${active.contract_id} v${detail?.contract_version || "1.0.0"}`;
  dom.linBundleModel.textContent = `${active.bundle_id || "--"}, ${active.champion_model} (${active.model_version})`;
  dom.linFeatureHash.textContent = active.feature_hash;
  dom.linFitEnd.textContent = detail?.fit_information_end ? formatUtc(detail.fit_information_end) : "Pending";
  const computeStr = `${fmtNum(active.compute_duration_ms, 2)} ms`;
  const reasonStr = active.outcome_reason || "realized";
  dom.linComputeMs.textContent = computeStr;
  dom.linOutcomeReason.textContent = reasonStr;
  if (dom.linComputeReason) {
    dom.linComputeReason.textContent = `${computeStr} (${reasonStr})`;
  }

  clearNode(dom.snapshotFeatureTableBody);
  const feats = detail?.snapshot_features || null;
  if (!feats || !Object.keys(feats).length) {
    const tr = document.createElement("tr");
    const td = makeEl(
      "td",
      "methodology-note",
      "Loading recorded feature snapshot…"
    );
    td.colSpan = 2;
    tr.appendChild(td);
    dom.snapshotFeatureTableBody.appendChild(tr);
  } else {
    for (const [fname, fval] of Object.entries(feats)) {
      const tr = document.createElement("tr");
      tr.appendChild(makeEl("td", "mono", fname));
      tr.appendChild(makeEl("td", "mono", typeof fval === "number" ? fmtNum(fval, 6) : String(fval)));
      dom.snapshotFeatureTableBody.appendChild(tr);
    }
  }
}

function renderEvidenceSection() {
  const ev = state.evidence;
  if (!ev) {
    dom.evidenceStatusBadge.textContent = "Unavailable";
    dom.evidenceStatusBadge.className = "badge badge-not-up";
    dom.realMarketGateHeadline.textContent = "Evidence endpoint did not return data.";
    dom.evidenceReportContent.hidden = true;
    return;
  }

  dom.evidenceNotes.textContent = ev.notes;
  const realOk = Boolean(ev.real_market_validated && ev.real_market_report);
  if (realOk) {
    dom.evidenceStatusBadge.textContent = "Real Market Validated";
    dom.evidenceStatusBadge.className = "badge badge-up";
    dom.realMarketGateCard.className = "gate-card is-validated";
    dom.realMarketGateHeadline.textContent = `Real Market Dataset Verified (${ev.real_market_report.dataset_id})`;
    dom.realMarketGateDetail.textContent =
      "Chronological walk-forward evaluation and holdout testing verified on ~60 historical market sessions.";
  } else {
    dom.evidenceStatusBadge.textContent = "Real Market: Unavailable (Smoke Only)";
    dom.evidenceStatusBadge.className = "badge badge-warn";
    dom.realMarketGateCard.className = "gate-card is-unavailable";
    dom.realMarketGateHeadline.textContent = "Real-Market Validation: UNAVAILABLE";
    dom.realMarketGateDetail.textContent =
      "No ~60-session real historical 1m market evaluation is published yet. Only the synthetic smoke fixture report below is available and must not be read as market edge.";
  }

  const manifest = ev.active_bundle_manifest;
  if (manifest) {
    dom.evBundleId.textContent = manifest.bundle_id || "--";
    dom.evChampion.textContent = `${manifest.champion_model || "--"} (${manifest.model_version || "--"})`;
    dom.evSelectionMetric.textContent = manifest.selection_metric || "brier_score";
    dom.evAbstainBand.textContent = `delta = ${manifest.abstain_band_delta ?? 0}`;
    dom.evFitInfoEnd.textContent = formatUtc(manifest.fit_information_end);
    dom.evHoldoutWindow.textContent = manifest.cutoffs
      ? `${formatUtc(manifest.cutoffs.holdout_start)} to ${formatUtc(manifest.cutoffs.holdout_end)}`
      : "--";
  }

  const report = ev.real_market_report || (ev.synthetic_smoke_reports && ev.synthetic_smoke_reports[0]) || null;
  if (!report) {
    dom.evidenceReportContent.hidden = true;
    return;
  }

  dom.evidenceReportContent.hidden = false;
  const cleanBanner = String(report.warning_banner || "SYNTHETIC FIXTURE REPORT ONLY").replace(/\s*[—–-]+\s*/g, ": ");
  dom.evReportBanner.textContent = report.is_real_market_data
    ? `Real-Market Evaluation Report (${report.dataset_id})`
    : `${cleanBanner} (${report.dataset_id})`;
  const cutoffs = report.cutoffs || {};
  dom.evReportSamples.textContent = `pre-holdout n=${cutoffs.pre_holdout_samples ?? "?"}, holdout n=${
    cutoffs.holdout_samples ?? "?"
  }, purge=${cutoffs.purge_seconds ?? 300}s`;

  clearNode(dom.evidenceModelTableBody);
  const holdout = report.holdout_summary || {};
  const valSummary = report.validation_summary || {};
  for (const modelKey of Object.keys(holdout)) {
    const h = holdout[modelKey];
    const vCal = valSummary[modelKey]?.calibrated || valSummary[modelKey]?.raw || null;
    const isChamp = modelKey === report.champion_model;
    const tr = document.createElement("tr");
    tr.appendChild(makeEl("td", "mono", `${modelKey}${isChamp ? " (champion)" : ""} [holdout]`));
    tr.appendChild(makeEl("td", "mono", String(h.n_samples ?? "--")));
    tr.appendChild(makeEl("td", "mono", fmtNum(h.brier_score, 4)));
    tr.appendChild(makeEl("td", "mono", fmtNum(h.log_loss, 4)));
    tr.appendChild(makeEl("td", "mono", fmtNum(h.ece, 4)));
    tr.appendChild(makeEl("td", "mono", fmtPct(h.balanced_accuracy, 1)));
    tr.appendChild(makeEl("td", "mono", fmtPct(h.coverage, 1)));
    tr.appendChild(makeEl("td", "mono", fmtPct(h.covered_error_rate, 1)));
    dom.evidenceModelTableBody.appendChild(tr);

    if (vCal) {
      const trV = document.createElement("tr");
      trV.appendChild(makeEl("td", "mono", `${modelKey} [oof-val]`));
      trV.appendChild(makeEl("td", "mono", String(vCal.n_samples ?? "--")));
      trV.appendChild(makeEl("td", "mono", fmtNum(vCal.brier_score, 4)));
      trV.appendChild(makeEl("td", "mono", fmtNum(vCal.log_loss, 4)));
      trV.appendChild(makeEl("td", "mono", fmtNum(vCal.ece, 4)));
      trV.appendChild(makeEl("td", "mono", fmtPct(vCal.balanced_accuracy, 1)));
      trV.appendChild(makeEl("td", "mono", fmtPct(vCal.coverage, 1)));
      trV.appendChild(makeEl("td", "mono", fmtPct(vCal.covered_error_rate, 1)));
      dom.evidenceModelTableBody.appendChild(trV);
    }
  }

  const rw = report.comparators?.random_walk_price;
  dom.evComparatorText.textContent = rw
    ? `Random walk comparator (${rw.definition}): n=${rw.n_samples}, hit_rate=${fmtPct(
        rw.hit_rate,
        1
      )}, balanced_accuracy=${fmtPct(rw.balanced_accuracy, 1)}.`
    : "No random walk comparator recorded.";

  clearNode(dom.evidenceFoldsBody);
  const folds = cutoffs.walk_forward_folds || [];
  const perFold = report.per_fold || [];
  folds.forEach((f, idx) => {
    const pf = perFold[idx] || {};
    const tr = document.createElement("tr");
    tr.appendChild(makeEl("td", "mono", `Fold ${f.fold}`));
    tr.appendChild(makeEl("td", "mono", `${formatShortTime(f.train_start)}..${formatShortTime(f.train_end)}`));
    tr.appendChild(makeEl("td", "mono", `${formatShortTime(f.val_start)}..${formatShortTime(f.val_end)}`));
    tr.appendChild(makeEl("td", "mono", `${pf.train_samples ?? "?"} / ${pf.val_samples ?? "?"}`));
    dom.evidenceFoldsBody.appendChild(tr);
  });

  clearNode(dom.evidenceCalibrationBody);
  const champHoldout = holdout[report.champion_model] || null;
  const bins = champHoldout?.calibration_bins || [];
  for (const b of bins) {
    const tr = document.createElement("tr");
    tr.appendChild(makeEl("td", "mono", `[${b.bin_range[0].toFixed(1)}, ${b.bin_range[1].toFixed(1)})`));
    tr.appendChild(makeEl("td", "mono", String(b.count)));
    tr.appendChild(makeEl("td", "mono", b.mean_pred_prob !== null ? fmtNum(b.mean_pred_prob, 3) : "--"));
    tr.appendChild(makeEl("td", "mono", b.empirical_up_rate !== null ? fmtPct(b.empirical_up_rate, 1) : "--"));
    dom.evidenceCalibrationBody.appendChild(tr);
  }
}

const ARCH_STAGE_SPECS = {
  ingest: {
    rule: "BLOCK · DELIVERY BARRIER",
    title: "Stage 01: Availability-Ordered Replay & Kafka Ingest",
    detail:
      "Streams 1-minute market records through KRaft topics with manual offset commits tied to PostgreSQL delivery barriers.",
    table: "raw.ingestion_runs, raw.run_delivery_progress",
    metric: (ctx) => `Processed: ${ctx.processedCount} events (${ctx.modeLabel})`,
    trace: (ctx) =>
      `Record trace: run=${ctx.runId}, logical_as_of=${ctx.logicalClock}, processed=${ctx.processedCount} Kafka records.`,
  },
  quarantine: {
    rule: "BLOCK · SECRET-REDACTED QUARANTINE",
    title: "Stage 02: Quarantine Gate & 1m Bar Finalization",
    detail:
      "Isolates malformed or null payloads with secret redaction and deduplicates finalized OHLCV bars on (run_id, ticker, bar_end).",
    table: "raw.ingestion_quarantine, marts.final_bars",
    metric: (ctx) => `Finalized: ${ctx.barCount} bars, Quarantined: ${ctx.quarantinedCount}`,
    trace: (ctx) =>
      ctx.latestBar
        ? `Record trace (${ctx.ticker}): bar_end=${formatShortTime(ctx.latestBar.bar_end)} O=${fmtNum(
            ctx.latestBar.open,
            2
          )} H=${fmtNum(ctx.latestBar.high, 2)} L=${fmtNum(ctx.latestBar.low, 2)} C=${fmtNum(ctx.latestBar.close, 2)} -> accepted.`
        : `Record trace: ${ctx.barCount} finalized bars, ${ctx.quarantinedCount} isolated to quarantine.`,
  },
  features: {
    rule: "BLOCK · WRITE-ONCE SHA-256 PARITY",
    title: "Stage 03: Canonical 14-Feature SQL Snapshot",
    detail:
      "Computes 14 causal 1m features in PostgreSQL after 20-bar warmup and freezes each input vector with a SHA-256 parity hash.",
    table: "marts.feature_snapshots, pipeline/features.py",
    metric: (ctx) => `Features: 14, Contract: ${ctx.contractVersion}`,
    trace: (ctx) =>
      ctx.activePred && ctx.snapshotFeats
        ? `Record trace (${formatShortTime(ctx.activePred.bar_end)}): close=${fmtNum(
            ctx.snapshotFeats.close,
            2
          )}, return_1m=${fmtNum(ctx.snapshotFeats.return_1m, 5)}, sma_spread_5_20=${fmtNum(
            ctx.snapshotFeats.sma_spread_5_20,
            5
          )}, hash=${ctx.activePred.feature_hash.slice(0, 12)}…`
        : "Record trace: 14 SQL features aligned with training schema; awaiting scored prediction snapshot.",
  },
  serving: {
    rule: "WARN · READ-ONLY & ABSTAIN GUARD",
    title: "Stage 04: Purged Inference & Realized Outcome Serving",
    detail:
      "Scores post-fit holdout windows with NO_SIGNAL abstention bands and joins realized +5m returns over read-only GET endpoints.",
    table: "marts.model_predictions, marts.realized_outcomes_v",
    metric: (ctx) => `Predictions: ${ctx.predCount}, Expired: ${ctx.expiredCount}`,
    trace: (ctx) =>
      ctx.activePred
        ? `Record trace (${formatShortTime(ctx.activePred.bar_end)}): P(UP)=${fmtPct(
            ctx.activePred.probability_up,
            1
          )} -> ${ctx.activePred.signal_label} (${ctx.activePred.outcome_status}${
            ctx.activePred.return_5m !== null ? `, ${fmtPct(ctx.activePred.return_5m, 3)}` : ""
          }).`
        : `Record trace: ${ctx.predCount} predictions served over read-only GET endpoints.`,
  },
};

function setDqCardState(cardEl, badgeEl, valueEl, { statusText, valueText, level }) {
  if (!cardEl || !badgeEl || !valueEl) return;
  badgeEl.textContent = statusText;
  valueEl.textContent = valueText;
  cardEl.className = level === "alert" ? "event-mark is-alert" : "event-mark";
  badgeEl.className =
    level === "alert" ? "dq-badge is-fail" : level === "warn" ? "dq-badge is-warn" : "dq-badge";
}

function renderArchitectureAndDq() {
  const run = getSelectedRun();
  const progressList = state.runDetail?.delivery_progress || [];
  const processedCount = progressList.reduce((acc, p) => acc + Number(p.processed_count || 0), 0);
  const quarantinedCount = progressList.reduce((acc, p) => acc + Number(p.quarantined_count || 0), 0);
  const expiredCount =
    state.previewMode === "stale" ? 3 : Number(run?.expired_backlog_count || 0);
  const barCount = state.barsChrono.length;
  const predCount = state.predictionsChrono.length;
  const manifest = state.evidence?.active_bundle_manifest || null;
  const contractVersion = manifest?.contract_version || "v1.0.0";
  const servesPostFit = state.runDetail?.serves_post_fit_window;
  const isModelDown =
    state.previewMode === "model_unavailable" ||
    (state.readiness && state.readiness.model_loaded === false);
  const isReadErr = state.previewMode === "error" || Boolean(state.lastError);
  const isEmpty = state.previewMode === "empty" || barCount === 0;

  if (dom.bpMetricIngest) {
    dom.bpMetricIngest.textContent = `Processed: ${processedCount || barCount}`;
  }
  if (dom.bpMetricQuarantine) {
    dom.bpMetricQuarantine.textContent = `Quarantined: ${quarantinedCount}`;
  }
  if (dom.bpMetricFeatures) {
    dom.bpMetricFeatures.textContent = `14 Features (${contractVersion})`;
  }
  if (dom.bpMetricServing) {
    dom.bpMetricServing.textContent = isModelDown
      ? "Model 503 Degraded"
      : `${predCount} Preds (Read-Only)`;
  }

  document.querySelectorAll("[data-arch-stage]").forEach((el) => {
    const isActive = el.getAttribute("data-arch-stage") === state.selectedArchStage;
    if (el.tagName.toLowerCase() === "button") {
      el.setAttribute("aria-pressed", isActive ? "true" : "false");
    } else {
      el.classList.toggle("is-active", isActive);
    }
  });

  const activePred = state.predictionsChrono.find((p) => p.prediction_id === state.selectedPredictionId) || null;
  const activeDetail = activePred ? state.predictionDetailsById.get(activePred.prediction_id) : null;
  const latestBar = state.barsChrono.length ? state.barsChrono[state.barsChrono.length - 1] : null;
  const spec = ARCH_STAGE_SPECS[state.selectedArchStage] || ARCH_STAGE_SPECS.ingest;
  const traceCtx = {
    processedCount: processedCount || barCount,
    modeLabel: run ? run.mode : state.previewMode,
    runId: run ? run.run_id : "none",
    logicalClock: run ? formatShortTime(run.logical_as_of) : "pending",
    ticker: state.selectedTicker || "MSFT",
    barCount,
    quarantinedCount,
    contractVersion,
    predCount,
    expiredCount,
    latestBar,
    activePred,
    snapshotFeats: activeDetail?.snapshot_features || null,
  };
  if (dom.archStageRule) dom.archStageRule.textContent = spec.rule;
  if (dom.archStageTitle) dom.archStageTitle.textContent = spec.title;
  if (dom.archStageDetail) dom.archStageDetail.textContent = spec.detail;
  if (dom.archStageTable) dom.archStageTable.textContent = spec.table;
  if (dom.archStageMetric) dom.archStageMetric.textContent = spec.metric(traceCtx);
  if (dom.archStageLiveTrace) dom.archStageLiveTrace.textContent = spec.trace(traceCtx);

  const preview = state.previewMode !== "live";
  const featureValues = activeDetail?.snapshot_features;
  const featureCount = featureValues ? Object.values(featureValues).filter((value) => value !== null && Number.isFinite(Number(value))).length : null;
  const barKeys = state.barsChrono.map((bar) => `${bar.ticker}|${bar.bar_end}`);
  const uniqueCount = new Set(barKeys).size;
  const descriptions = [
    [dom.dqCardFreshness, dom.dqStatusFreshness, dom.dqValFreshness, preview ? "UI PREVIEW" : "RECORDED", `${expiredCount} expired decisions`, expiredCount ? "warn" : "pass"],
    [dom.dqCardVolume, dom.dqStatusVolume, dom.dqValVolume, "LOADED", `${barCount} bars · ${predCount} predictions`, isEmpty ? "warn" : "pass"],
    [dom.dqCardSchema, dom.dqStatusSchema, dom.dqValSchema, "METADATA", contractVersion, isReadErr ? "warn" : "pass"],
    [dom.dqCardCompleteness, dom.dqStatusCompleteness, dom.dqValCompleteness, featureCount === null ? "NOT LOADED" : "SELECTED INPUT", featureCount === null ? "Select a prediction" : `${featureCount} / 14 feature values`, featureCount === 14 ? "pass" : "warn"],
    [dom.dqCardUniqueness, dom.dqStatusUniqueness, dom.dqValUniqueness, barCount ? "LOADED KEYS" : "NO RECORDS", `${uniqueCount} unique / ${barCount} bar keys`, uniqueCount === barCount ? "pass" : "warn"],
    [dom.dqCardValidity, dom.dqStatusValidity, dom.dqValValidity, "RUN METADATA", servesPostFit === true ? "After fit cutoff" : servesPostFit === false ? "Before fit cutoff" : "Cutoff unavailable", servesPostFit === true ? "pass" : "warn"],
  ];
  for (const [card, badge, value, statusText, valueText, level] of descriptions) {
    setDqCardState(card, badge, value, { statusText, valueText, level });
  }
  if (dom.dqPassCount) dom.dqPassCount.textContent = preview ? "Preview" : "Recorded";
  if (dom.dqPassLabel) dom.dqPassLabel.textContent = "not a live test report";
  if (dom.dqQuarantineCount) dom.dqQuarantineCount.textContent = String(quarantinedCount);
  if (dom.dqExpiredCount) dom.dqExpiredCount.textContent = String(expiredCount);
  if (dom.dqPostFitStatus) {
    dom.dqPostFitStatus.textContent =
      servesPostFit === true ? "VALID HOLDOUT" : servesPostFit === false ? "PRE-FIT WARN" : "CHECKING";
  }
  if (dom.dqContractStatus) {
    dom.dqContractStatus.textContent = isModelDown ? "MODEL 503" : "CONTRACT LOCKED";
  }
}

function renderAll() {
  renderTopProvenance();
  renderRunAndTickerControls();
  renderAlertBanner();
  renderOverview();
  renderArchitectureAndDq();
  renderPredictionsArea();
  renderEvidenceSection();
}

function revealDemoSection(selector) {
  const section = document.querySelector(selector);
  if (!section) return;
  section.scrollIntoView({ behavior: window.matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth", block: "start" });
  const heading = section.querySelector("h2");
  heading?.setAttribute("tabindex", "-1");
  heading?.focus({ preventScroll: true });
}

async function runDemoStep(step) {
  stopPlayback();
  state.activeDemoStep = step;

  if (step === "stale") {
    state.previewMode = state.previewMode === "stale" ? "live" : "stale";
    if (dom.demoGuideCaption) {
      dom.demoGuideCaption.textContent =
        state.previewMode === "stale"
          ? "Simulated stale-input UI: the warning and example expired count are previews. Recorded results are unchanged."
          : "Recorded view restored. Diagnostics describe the loaded snapshot, not a new test run.";
    }
    renderAll();
    return;
  }

  state.previewMode = "live";
  if (step === "horizon") {
    if (state.predictionsChrono.length === 0 && state.tickers.includes("MSFT") && state.selectedTicker !== "MSFT") {
      state.selectedTicker = "MSFT";
      await loadRunScopedData();
    }
    state.scrubIndex = Math.max(0, state.barsChrono.length - 1);
    const realized = [...state.predictionsChrono].reverse().find((p) => p.outcome_status === "realized");
    const targetPred = realized || state.predictionsChrono[state.predictionsChrono.length - 1] || null;
    if (dom.demoGuideCaption) {
      dom.demoGuideCaption.textContent = targetPred
        ? `Locked onto ${formatShortTime(targetPred.bar_end)} forecast showing its entry reference line through +5m target (${formatShortTime(
            targetPred.target_at
          )}).`
        : "Showing canonical 1m finalized bars across the full replay timeline.";
    }
    renderRunAndTickerControls();
    if (targetPred) {
      await selectPrediction(targetPred.prediction_id);
    } else {
      renderAll();
    }
    revealDemoSection("#overview-panel");
    return;
  }

  if (step === "detail" || step === "evidence") {
    if (dom.demoGuideCaption) dom.demoGuideCaption.textContent = step === "detail"
      ? "Inspect the selected decision, its model contributions and the exact input values stored at prediction time."
      : "Compare the candidate with its baseline. Synthetic fixture scores verify the demo, not market performance.";
    renderAll();
    revealDemoSection(step === "detail" ? "#detail-panel" : "#evidence-panel");
    return;
  }

  if (step === "abstain") {
    if (state.predictionsChrono.length === 0 && state.tickers.includes("MSFT") && state.selectedTicker !== "MSFT") {
      state.selectedTicker = "MSFT";
      await loadRunScopedData();
    }
    state.scrubIndex = Math.max(0, state.barsChrono.length - 1);
    const abstained = [...state.predictionsChrono].reverse().find((p) => p.signal_label === "NO_SIGNAL");
    if (dom.demoGuideCaption) {
      dom.demoGuideCaption.textContent = abstained
        ? `Showing abstained NO_SIGNAL decision (${fmtPct(
            abstained.probability_up,
            1
          )}) inside confidence deadband while binary UP / NOT_UP target remains unchanged.`
        : "This recorded run contains no abstained decisions. No abstention example is being generated.";
    }
    renderRunAndTickerControls();
    if (abstained) {
      await selectPrediction(abstained.prediction_id);
    } else {
      renderAll();
    }
    return;
  }

  if (step === "pipeline") {
    state.selectedArchStage = "features";
    if (dom.demoGuideCaption) {
      dom.demoGuideCaption.textContent =
        "Inspecting Stage 03: PostgreSQL computes 14 causal features and freezes each vector with a SHA-256 hash.";
    }
    renderAll();
    revealDemoSection("#architecture-panel");
  }
}

async function loadRunScopedData() {
  const run = getSelectedRun();
  if (!run) {
    state.runDetail = null;
    state.tickers = [];
    state.selectedTicker = null;
    state.barsChrono = [];
    state.predictionsChrono = [];
    state.outcomesSummary = null;
    state.scrubIndex = 0;
    renderAll();
    return;
  }

  const [detailRes, tickersRes] = await Promise.all([
    fetchJson(`/api/v1/runs/${encodeURIComponent(run.run_id)}`),
    fetchJson(`/api/v1/tickers?run_id=${encodeURIComponent(run.run_id)}&dataset_id=${encodeURIComponent(run.dataset_id)}`),
  ]);

  if (detailRes.ok) state.runDetail = detailRes.payload;
  const tickers = tickersRes.ok && tickersRes.payload?.tickers ? tickersRes.payload.tickers : [];
  state.tickers = tickers;
  if (!tickers.includes(state.selectedTicker)) {
    state.selectedTicker = tickers[0] || null;
  }

  if (!state.selectedTicker) {
    state.barsChrono = [];
    state.predictionsChrono = [];
    state.outcomesSummary = null;
    state.scrubIndex = 0;
    renderAll();
    return;
  }

  const prevAtEnd = state.scrubIndex >= Math.max(0, state.barsChrono.length - 1);
  const tickerParam = encodeURIComponent(state.selectedTicker);
  const runParam = encodeURIComponent(run.run_id);
  const dsParam = encodeURIComponent(run.dataset_id);

  const [barsRes, predsRes] = await Promise.all([
    fetchJson(`/api/v1/bars?run_id=${runParam}&dataset_id=${dsParam}&ticker=${tickerParam}&limit=300`),
    fetchJson(`/api/v1/predictions?run_id=${runParam}&dataset_id=${dsParam}&ticker=${tickerParam}&limit=200`),
  ]);

  if (!barsRes.ok || !predsRes.ok) {
    state.lastError =
      barsRes.payload?.detail?.message ||
      predsRes.payload?.detail?.message ||
      "Unable to query finalized bars or predictions.";
  } else {
    state.lastError = null;
  }

  const rawBars = barsRes.ok && barsRes.payload?.bars ? barsRes.payload.bars : [];
  state.barsChrono = [...rawBars].reverse();
  const rawPreds = predsRes.ok && predsRes.payload?.predictions ? predsRes.payload.predictions : [];
  state.predictionsChrono = [...rawPreds].reverse();

  if (prevAtEnd || state.scrubIndex >= state.barsChrono.length) {
    state.scrubIndex = Math.max(0, state.barsChrono.length - 1);
  }

  renderAll();
  const activePreds = getEffectivePredictions(getEffectiveBars());
  const defaultPred =
    [...activePreds].reverse().find((p) => p.outcome_status === "realized") ||
    activePreds[activePreds.length - 1] ||
    null;
  if (state.selectedPredictionId && activePreds.some((p) => p.prediction_id === state.selectedPredictionId)) {
    await selectPrediction(state.selectedPredictionId);
  } else if (defaultPred) {
    await selectPrediction(defaultPred.prediction_id);
  }
}

async function refreshAll() {
  const [readyRes, runsRes, evRes] = await Promise.all([
    fetchJson("/api/v1/health/ready"),
    fetchJson("/api/v1/runs?limit=20"),
    fetchJson("/api/v1/evidence"),
  ]);

  if (readyRes.payload) state.readiness = readyRes.payload;
  if (evRes.ok) state.evidence = evRes.payload;

  if (runsRes.ok && runsRes.payload?.runs) {
    state.runs = runsRes.payload.runs;
    if (!state.runs.some((r) => r.run_id === state.selectedRunId)) {
      state.selectedRunId = state.runs[0]?.run_id || null;
    }
    state.lastError = null;
  } else if (!runsRes.ok) {
    state.lastError =
      runsRes.payload?.detail?.message || "Could not reach run history endpoint.";
  }

  await loadRunScopedData();
}

function stopPlayback() {
  state.playing = false;
  if (state.playTimer !== null) {
    window.clearInterval(state.playTimer);
    state.playTimer = null;
  }
  renderRunAndTickerControls();
}

function startPlayback() {
  if (state.barsChrono.length <= 1) return;
  if (state.scrubIndex >= state.barsChrono.length - 1) {
    state.scrubIndex = 0;
  }
  state.playing = true;
  const intervalMs = Number(dom.speedSelect.value) || 1200;
  state.playTimer = window.setInterval(() => {
    if (state.scrubIndex >= state.barsChrono.length - 1) {
      stopPlayback();
      return;
    }
    state.scrubIndex += 1;
    renderRunAndTickerControls();
    renderOverview();
    renderPredictionsArea();
  }, intervalMs);
  renderRunAndTickerControls();
}

dom.refreshBtn.addEventListener("click", () => refreshAll());
dom.retryBtn.addEventListener("click", () => refreshAll());

dom.runSelect.addEventListener("change", () => {
  state.selectedRunId = dom.runSelect.value || null;
  stopPlayback();
  state.selectedPredictionId = null;
  loadRunScopedData();
});

dom.tickerSelect.addEventListener("change", () => {
  state.selectedTicker = dom.tickerSelect.value || null;
  stopPlayback();
  state.selectedPredictionId = null;
  loadRunScopedData();
});

dom.timelineSlider.addEventListener("input", () => {
  state.scrubIndex = Number(dom.timelineSlider.value) || 0;
  stopPlayback();
  renderRunAndTickerControls();
  renderOverview();
  renderPredictionsArea();
});

dom.stepBackBtn.addEventListener("click", () => {
  stopPlayback();
  state.scrubIndex = Math.max(0, state.scrubIndex - 1);
  renderRunAndTickerControls();
  renderOverview();
  renderPredictionsArea();
});

dom.stepForwardBtn.addEventListener("click", () => {
  stopPlayback();
  state.scrubIndex = Math.min(Math.max(0, state.barsChrono.length - 1), state.scrubIndex + 1);
  renderRunAndTickerControls();
  renderOverview();
  renderPredictionsArea();
});

dom.playPauseBtn.addEventListener("click", () => {
  if (state.playing) {
    stopPlayback();
  } else {
    startPlayback();
  }
});

dom.speedSelect.addEventListener("change", () => {
  if (state.playing) {
    stopPlayback();
    startPlayback();
  }
});

dom.statePreviewSelect.addEventListener("change", () => {
  state.previewMode = dom.statePreviewSelect.value;
  state.activeDemoStep = state.previewMode === "stale" ? "stale" : state.activeDemoStep === "stale" ? "horizon" : state.activeDemoStep;
  stopPlayback();
  if (dom.demoGuideCaption) {
    dom.demoGuideCaption.textContent =
      state.previewMode === "live"
        ? "Inspect finalized 1m UTC bars with immutable +5m forecast markers and realized target windows."
        : `Inspecting simulated edge state: ${state.previewMode}. Finalized read views degrade safely.`;
  }
  renderAll();
});

dom.pollToggle.addEventListener("change", () => {
  if (state.pollTimer !== null) {
    window.clearInterval(state.pollTimer);
    state.pollTimer = null;
  }
  if (dom.pollToggle.checked) {
    state.pollTimer = window.setInterval(() => {
      if (!document.hidden && state.previewMode === "live") {
        refreshAll();
      }
    }, 10000);
  }
});

dom.toggleChartTableBtn.addEventListener("click", () => {
  const expanded = dom.toggleChartTableBtn.getAttribute("aria-expanded") === "true";
  dom.toggleChartTableBtn.setAttribute("aria-expanded", expanded ? "false" : "true");
  dom.toggleChartTableBtn.textContent = expanded ? "Show Chart Data Table" : "Hide Chart Data Table";
  dom.chartDataTableWrap.hidden = expanded;
});

document.querySelectorAll("[data-arch-stage]").forEach((el) => {
  const selectStage = () => {
    const next = el.getAttribute("data-arch-stage");
    if (!next) return;
    state.selectedArchStage = next;
    renderArchitectureAndDq();
  };
  el.addEventListener("click", selectStage);
  el.addEventListener("keydown", (ev) => {
    if (ev.key === "Enter" || ev.key === " ") {
      ev.preventDefault();
      selectStage();
    }
  });
});

document.querySelectorAll("[data-demo-step]").forEach((btn) => {
  btn.addEventListener("click", () => {
    const step = btn.getAttribute("data-demo-step");
    if (step) runDemoStep(step);
  });
});

refreshAll();
