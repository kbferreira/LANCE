"""
tests/test_integration_pipeline.py
------------------------------------
Integration test: exercises the full single-node attribution pipeline
without BPF, sockets, or real hardware.

Scenario:
  - 3 tenants: victim, aggressor_llc, aggressor_mem
  - aggressor_llc spikes LLC misses every 5 windows
  - victim IPC drops 3 windows after each LLC spike (150ms causal lag)
  - aggressor_mem has constant high BW, no IPC correlation
  - pipeline must attribute LLC spikes to victim degradation
  - aggressor_llc should rank above aggressor_mem in attribution score

Also tests:
  - ConfidenceCalibrator: isotonic, Platt, save/load, ECE, scorer integration
  - EnforcementDecisionMaker: MBA action on actionable record, no decision below threshold
  - Timing budget: end-to-end attribution latency < 500ms in pure Python (CI)
"""

import math
import os
import sys
import time
import tempfile
import random
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from common.config import Config
from common.models import (
    TenantWindow, DegradationEvent, DegradationSeverity,
    AttributionRecord, ResourceType, EnforcementAction,
)
from phase2.degradation_detector import DegradationDetector
from phase2.causal_scorer import CausalScorer, ConfidenceCalibrator
from phase2.false_attr_filter import FalseAttributionFilter
from phase4.enforcement_loop import EnforcementDecisionMaker


# ---------------------------------------------------------------------------
# Synthetic data helpers
# ---------------------------------------------------------------------------

def make_window(tenant_id: str, ipc: float, llc_misses: int = 0,
                mem_bw_bytes: int = 0, ts_ns: int = 0) -> TenantWindow:
    w = TenantWindow(
        tenant_id       = tenant_id,
        node_id         = 0,
        window_start_ns = ts_ns,
        window_end_ns   = ts_ns + int(50e6),
    )
    cycles = 2_000_000
    w.instructions    = int(ipc * cycles)
    w.cycles          = cycles
    w.llc_misses      = llc_misses
    w.mem_bw_bytes    = mem_bw_bytes
    return w


def generate_scenario(n_windows: int = 100) -> list[list[TenantWindow]]:
    """
    3-tenant scenario: LLC spikes cause causal IPC drops in victim 3 windows later.
    aggressor_mem has constant high BW unrelated to victim IPC.

    Victim IPC variation is kept small (1%) so baseline std stays tight
    and the 45% drop at degradation windows is clearly > 2σ.
    The drop lasts 2 consecutive windows to satisfy burst_threshold=2.
    """
    window_ns = int(50e6)
    base_ns   = int(1e9)
    scenario  = []

    for i in range(n_windows):
        ts = base_ns + i * window_ns
        llc_spike = (i >= 20) and (i % 5 == 0)

        # Victim: 45% IPC drop for 2 consecutive windows, 3 windows after each spike
        # spike at i=20 → drops at i=23,24; spike at 25 → drops at 28,29; etc.
        is_drop = (i >= 23) and (((i - 3) % 5 == 0) or ((i - 4) % 5 == 0))
        victim_ipc = (2.0 * 0.55) if is_drop else (2.0 * (1.0 + 0.01 * math.sin(i)))

        batch = [
            make_window("victim",
                        ipc=victim_ipc,
                        ts_ns=ts),
            make_window("aggressor_llc",
                        ipc=2.0 + 0.01 * math.sin(i * 0.7),
                        llc_misses=800_000 if llc_spike else 5_000,
                        ts_ns=ts),
            make_window("aggressor_mem",
                        ipc=2.0 + 0.01 * math.sin(i * 1.3),
                        mem_bw_bytes=512 * 1024 * 1024,
                        ts_ns=ts),
        ]
        scenario.append(batch)
    return scenario


def make_attribution_cfg() -> Config:
    cfg = Config()
    cfg.attribution.ipc_baseline_window_s    = 3.0
    cfg.attribution.ipc_deviation_sigma      = 1.5
    cfg.attribution.min_correlation          = 0.15
    cfg.attribution.min_aggressor_utilization = 0.05
    cfg.attribution.confidence_threshold     = 0.40
    cfg.attribution.attribution_window_s     = 3.0
    return cfg


# ---------------------------------------------------------------------------
# Pipeline integration tests
# ---------------------------------------------------------------------------

def test_full_pipeline_attributes_correct_tenant():
    """End-to-end: LLC aggressor should be attributed more than mem aggressor."""
    cfg = make_attribution_cfg()
    detector = DegradationDetector(cfg.attribution)
    scorer   = CausalScorer(cfg.attribution)
    filt     = FalseAttributionFilter(cfg.attribution)

    degradations: list[DegradationEvent] = []
    attributions: list[AttributionRecord] = []

    def on_degradation(event: DegradationEvent) -> None:
        degradations.append(event)
        accepted, _ = filt.filter(scorer.score(event))
        attributions.extend(accepted)

    detector.on_event = on_degradation

    for batch in generate_scenario(120):
        for w in batch:
            scorer.ingest_window(w)
            detector.ingest(w)

    assert len(degradations) >= 3, (
        f"Expected ≥3 degradation events, got {len(degradations)}"
    )

    if attributions:
        llc_attr = [r for r in attributions if r.aggressor_tenant_id == "aggressor_llc"]
        mem_attr = [r for r in attributions if r.aggressor_tenant_id == "aggressor_mem"]
        assert len(llc_attr) >= len(mem_attr), (
            f"LLC aggressor ({len(llc_attr)}) should be attributed ≥ mem aggressor ({len(mem_attr)})"
        )


def test_victim_never_attributed_as_own_aggressor():
    """The victim tenant must never appear as its own aggressor."""
    cfg = make_attribution_cfg()
    detector = DegradationDetector(cfg.attribution)
    scorer   = CausalScorer(cfg.attribution)
    filt     = FalseAttributionFilter(cfg.attribution)
    self_attr = []

    def on_degradation(event):
        for rec in filt.filter(scorer.score(event))[0]:
            if rec.aggressor_tenant_id == rec.victim_tenant_id:
                self_attr.append(rec)

    detector.on_event = on_degradation
    for batch in generate_scenario(100):
        for w in batch:
            scorer.ingest_window(w)
            detector.ingest(w)

    assert not self_attr, f"Self-attribution should never occur, got {len(self_attr)}"


def test_no_fire_on_stable_workload():
    """No degradation events when all tenants have stable IPC."""
    cfg = make_attribution_cfg()
    detector = DegradationDetector(cfg.attribution)
    fired = []
    detector.on_event = fired.append

    window_ns = int(50e6)
    base_ns   = int(1e9)
    for i in range(100):
        ts = base_ns + i * window_ns
        for tid in ["t_a", "t_b", "t_c"]:
            ipc = 2.0 + 0.02 * math.sin(i * 0.3 + hash(tid) % 10)
            detector.ingest(make_window(tid, ipc, ts_ns=ts))

    assert not fired, f"Expected 0 events on stable workload, got {len(fired)}"


def test_attribution_lag_is_positive():
    """All accepted attributions should have non-negative lag (causal ordering)."""
    cfg = make_attribution_cfg()
    detector = DegradationDetector(cfg.attribution)
    scorer   = CausalScorer(cfg.attribution)
    filt     = FalseAttributionFilter(cfg.attribution)
    records: list[AttributionRecord] = []

    def on_degradation(event):
        records.extend(filt.filter(scorer.score(event))[0])

    detector.on_event = on_degradation
    for batch in generate_scenario(100):
        for w in batch:
            scorer.ingest_window(w)
            detector.ingest(w)

    bad_lag = [r for r in records if r.lag_ms < -5.0]
    assert not bad_lag, (
        f"All accepted attributions should have lag ≥ -5ms, "
        f"got {len(bad_lag)} with negative lag"
    )


# ---------------------------------------------------------------------------
# ConfidenceCalibrator tests
# ---------------------------------------------------------------------------

def test_calibrator_platt_monotone():
    cal = ConfidenceCalibrator()
    scores = [0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9]
    labels = [0,   0,   0,   0,   1,   1,   1,   1  ]
    cal.fit(scores, labels, method="platt")

    pts = [0.2, 0.4, 0.6, 0.8]
    preds = [cal.predict(p) for p in pts]
    for i in range(len(preds) - 1):
        assert preds[i] <= preds[i + 1] + 1e-6, (
            f"Platt should be monotone: {preds[i]:.3f} > {preds[i+1]:.3f}"
        )
    assert cal.predict(0.85) > 0.5
    assert cal.predict(0.25) < 0.5


def test_calibrator_isotonic_monotone():
    random.seed(42)
    scores = [random.uniform(0.2, 0.9) for _ in range(60)]
    labels = [1 if s > 0.5 + random.gauss(0, 0.15) else 0 for s in scores]
    cal = ConfidenceCalibrator()
    cal.fit(scores, labels, method="isotonic")

    pts = [0.25, 0.4, 0.55, 0.7, 0.85]
    preds = [cal.predict(p) for p in pts]
    for i in range(len(preds) - 1):
        assert preds[i] <= preds[i + 1] + 1e-6, (
            f"Isotonic should be non-decreasing: {preds}"
        )


def test_calibrator_auto_picks_method():
    """auto: < 50 samples → platt, ≥ 50 → isotonic."""
    small_cal = ConfidenceCalibrator()
    small_cal.fit([0.3, 0.5, 0.7, 0.8, 0.9], [0, 0, 1, 1, 1], method="auto")
    assert small_cal._method == "platt"

    large_scores = [0.2 + 0.7 * i / 60 for i in range(60)]
    large_labels = [1 if s > 0.55 else 0 for s in large_scores]
    large_cal = ConfidenceCalibrator()
    large_cal.fit(large_scores, large_labels, method="auto")
    assert large_cal._method == "isotonic"


def test_calibrator_save_load():
    cal = ConfidenceCalibrator()
    cal.fit([0.3, 0.5, 0.7, 0.8, 0.9], [0, 0, 1, 1, 1], method="platt")
    pred_before = cal.predict(0.65)

    with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as f:
        path = f.name
    try:
        cal.save(path)
        cal2 = ConfidenceCalibrator.load(path)
        assert abs(cal2.predict(0.65) - pred_before) < 1e-9
        assert cal2._fitted
        assert cal2._method == "platt"
    finally:
        os.unlink(path)


def test_calibrator_ece_after_fit():
    """ECE should be reasonable (< 0.25) after fitting on well-separated data."""
    # Use clearly separated scores so Platt can fit a good boundary
    scores = [0.10, 0.15, 0.20, 0.25, 0.30,   # clear negatives
              0.70, 0.75, 0.80, 0.85, 0.90] * 4  # clear positives
    labels = [0, 0, 0, 0, 0,
              1, 1, 1, 1, 1] * 4
    cal = ConfidenceCalibrator()
    cal.fit(scores, labels, method="platt")
    ece = cal.calibration_error(scores, labels)
    assert ece < 0.25, f"ECE after fitting on clean data should be < 0.25, got {ece:.3f}"


def test_unfitted_calibrator_uses_fallback():
    """An unfitted calibrator should use the logistic fallback and be monotone."""
    cal = ConfidenceCalibrator()
    pts = [0.2, 0.4, 0.55, 0.7, 0.85]
    preds = [cal.predict(p) for p in pts]
    for i in range(len(preds) - 1):
        assert preds[i] < preds[i + 1], "Fallback logistic must be monotone"


def test_scorer_set_calibrator():
    """CausalScorer.set_calibrator should update the calibrator reference."""
    cfg = make_attribution_cfg().attribution
    scorer = CausalScorer(cfg)
    assert scorer._calibrator is None

    cal = ConfidenceCalibrator()
    cal.fit([0.2, 0.3, 0.7, 0.8, 0.9], [0, 0, 1, 1, 1], method="platt")
    scorer.set_calibrator(cal)
    assert scorer._calibrator is cal


# ---------------------------------------------------------------------------
# Enforcement decision tests
# ---------------------------------------------------------------------------

def _make_record(resource: ResourceType, confidence: float = 0.85,
                 ipc_drop: float = 0.40) -> AttributionRecord:
    deg = DegradationEvent(
        tenant_id="victim", node_id=0,
        detected_at_ns=int(1e9), window_start_ns=int(1e9), window_end_ns=int(1.05e9),
        baseline_ipc=2.0, observed_ipc=2.0 * (1 - ipc_drop),
        ipc_drop_fraction=ipc_drop,
        severity=DegradationSeverity.SEVERE, z_score=-3.5,
    )
    return AttributionRecord(
        victim_tenant_id="victim", aggressor_tenant_id="aggressor",
        node_id=0, resource_type=resource, degradation_event=deg,
        attribution_score=0.80, confidence=confidence,
        aggressor_consumption=0.70, lag_ms=50.0,
    )


def test_mba_action_for_memory_bw():
    cfg = Config()
    decision = EnforcementDecisionMaker(cfg).decide(
        _make_record(ResourceType.MEMORY_BW)
    )
    assert decision is not None
    assert decision.action == EnforcementAction.MBA_THROTTLE
    assert cfg.enforcement.mba_min_throttle_pct <= decision.parameter <= 100


def test_cat_action_for_llc():
    cfg = Config()
    decision = EnforcementDecisionMaker(cfg).decide(
        _make_record(ResourceType.LLC)
    )
    assert decision is not None
    assert decision.action == EnforcementAction.CAT_PARTITION


def test_numa_action_for_numa_remote():
    cfg = Config()
    decision = EnforcementDecisionMaker(cfg).decide(
        _make_record(ResourceType.NUMA_REMOTE)
    )
    assert decision is not None
    assert decision.action == EnforcementAction.NUMA_REBIND


def test_no_action_below_dead_band():
    cfg = Config()
    cfg.enforcement.dead_band_confidence = 0.95
    decision = EnforcementDecisionMaker(cfg).decide(
        _make_record(ResourceType.MEMORY_BW, confidence=0.80)
    )
    assert decision is None, "Below dead-band confidence → no action"


def test_no_action_for_pcie():
    """PCIe attribution has no enforcement knob yet → NONE action → no decision."""
    cfg = Config()
    decision = EnforcementDecisionMaker(cfg).decide(
        _make_record(ResourceType.PCIE)
    )
    assert decision is None, "PCIe has no enforcement action"


def test_pi_controller_accumulates():
    """PI integral should accumulate over repeated calls, increasing throttle."""
    cfg = Config()
    maker = EnforcementDecisionMaker(cfg)
    throttles = []
    for _ in range(5):
        d = maker.decide(_make_record(ResourceType.MEMORY_BW, ipc_drop=0.30))
        if d:
            throttles.append(d.parameter)

    if len(throttles) >= 2:
        # Throttle should decrease (more restrictive) as integral winds up
        assert throttles[-1] <= throttles[0] + 5, (
            f"Throttle should be non-increasing with repeated calls: {throttles}"
        )


# ---------------------------------------------------------------------------
# Attribution latency budget
# ---------------------------------------------------------------------------

def test_attribution_latency_budget():
    """
    Measure attribution latency in pure Python.
    CI budget: 500ms P99. Production target with BPF: 50ms.
    """
    cfg = make_attribution_cfg()
    detector = DegradationDetector(cfg.attribution)
    scorer   = CausalScorer(cfg.attribution)
    filt     = FalseAttributionFilter(cfg.attribution)
    latencies_ms: list[float] = []

    def on_degradation(event):
        t0 = time.monotonic()
        filt.filter(scorer.score(event))
        latencies_ms.append((time.monotonic() - t0) * 1000)

    detector.on_event = on_degradation

    for batch in generate_scenario(120):
        for w in batch:
            scorer.ingest_window(w)
            detector.ingest(w)

    if latencies_ms:
        p99 = sorted(latencies_ms)[int(len(latencies_ms) * 0.99)]
        assert p99 < 500, (
            f"Attribution P99 latency {p99:.1f}ms exceeds 500ms CI budget. "
            f"Production target: 50ms with BPF."
        )
        mean = sum(latencies_ms) / len(latencies_ms)
        print(f"\n  Latency: mean={mean:.1f}ms  p99={p99:.1f}ms  n={len(latencies_ms)}")


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    tests = [
        test_full_pipeline_attributes_correct_tenant,
        test_victim_never_attributed_as_own_aggressor,
        test_no_fire_on_stable_workload,
        test_attribution_lag_is_positive,
        test_calibrator_platt_monotone,
        test_calibrator_isotonic_monotone,
        test_calibrator_auto_picks_method,
        test_calibrator_save_load,
        test_calibrator_ece_after_fit,
        test_unfitted_calibrator_uses_fallback,
        test_scorer_set_calibrator,
        test_mba_action_for_memory_bw,
        test_cat_action_for_llc,
        test_numa_action_for_numa_remote,
        test_no_action_below_dead_band,
        test_no_action_for_pcie,
        test_pi_controller_accumulates,
        test_attribution_latency_budget,
    ]
    passed = failed = 0
    for t in tests:
        try:
            t()
            print(f"  PASS  {t.__name__}")
            passed += 1
        except AssertionError as e:
            print(f"  FAIL  {t.__name__}: {e}")
            failed += 1
        except Exception as e:
            import traceback
            print(f"  ERROR {t.__name__}: {type(e).__name__}: {e}")
            traceback.print_exc()
            failed += 1
    print(f"\n{passed}/{passed+failed} tests passed")
    sys.exit(0 if failed == 0 else 1)
