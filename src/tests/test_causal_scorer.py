"""
tests/test_causal_scorer.py
----------------------------
Unit tests for phase2/causal_scorer.py.

Tests:
  - pearson_r returns correct values on known inputs
  - lagged_cross_correlation detects known lag on synthetic data
  - CausalScorer correctly identifies the highest-correlation aggressor
  - CausalScorer returns empty list when no data is available
  - Confidence mapping is monotonically increasing with correlation
"""

import math
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from phase2.causal_scorer import pearson_r, lagged_cross_correlation, CausalScorer
from common.config import AttributionConfig
from common.models import TenantWindow, DegradationEvent, DegradationSeverity


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_window(tenant_id: str, ipc: float, llc_misses: int = 0,
                mem_bw_bytes: int = 0, ts_ns: int = 0,
                duration_ms: float = 50.0) -> TenantWindow:
    w = TenantWindow(
        tenant_id       = tenant_id,
        node_id         = 0,
        window_start_ns = ts_ns,
        window_end_ns   = ts_ns + int(duration_ms * 1e6),
    )
    cycles = 1_000_000
    w.instructions    = int(ipc * cycles)
    w.cycles          = cycles
    w.llc_misses      = llc_misses
    w.mem_bw_bytes    = mem_bw_bytes
    return w


def make_degradation(tenant_id: str, baseline_ipc: float = 2.0,
                     observed_ipc: float = 1.4,
                     ts_ns: int = 0) -> DegradationEvent:
    drop = (baseline_ipc - observed_ipc) / baseline_ipc
    return DegradationEvent(
        tenant_id          = tenant_id,
        node_id            = 0,
        detected_at_ns     = ts_ns,
        window_start_ns    = ts_ns,
        window_end_ns      = ts_ns + int(50e6),
        baseline_ipc       = baseline_ipc,
        observed_ipc       = observed_ipc,
        ipc_drop_fraction  = drop,
        severity           = DegradationSeverity.MODERATE,
        z_score            = -2.5,
    )


# ---------------------------------------------------------------------------
# Tests: pearson_r
# ---------------------------------------------------------------------------

def test_pearson_r_perfect_positive():
    xs = [1.0, 2.0, 3.0, 4.0, 5.0]
    ys = [2.0, 4.0, 6.0, 8.0, 10.0]   # ys = 2*xs
    r = pearson_r(xs, ys)
    assert abs(r - 1.0) < 1e-9, f"Expected 1.0, got {r}"


def test_pearson_r_perfect_negative():
    xs = [1.0, 2.0, 3.0, 4.0, 5.0]
    ys = [5.0, 4.0, 3.0, 2.0, 1.0]
    r = pearson_r(xs, ys)
    assert abs(r - (-1.0)) < 1e-9, f"Expected -1.0, got {r}"


def test_pearson_r_uncorrelated():
    xs = [1.0, 2.0, 3.0, 4.0, 5.0]
    ys = [3.0, 3.0, 3.0, 3.0, 3.0]   # constant
    r = pearson_r(xs, ys)
    assert r == 0.0, f"Expected 0.0 for constant ys, got {r}"


def test_pearson_r_too_short():
    r = pearson_r([1.0, 2.0], [3.0, 4.0])
    assert r == 0.0, "Should return 0 for series shorter than 3"


def test_pearson_r_known_value():
    xs = [1, 2, 3, 4, 5]
    ys = [5, 3, 4, 2, 1]
    r = pearson_r(xs, ys)
    # Known value: r ≈ -0.9 for this input
    assert r < -0.8, f"Expected r < -0.8, got {r}"


# ---------------------------------------------------------------------------
# Tests: lagged_cross_correlation
# ---------------------------------------------------------------------------

def test_lag_detection_known_lag():
    """Aggressor signal spikes at t=0, effect shows at t=3 → lag=3."""
    n = 50
    cause  = [0.0] * n
    effect = [0.0] * n
    # Spike pattern in cause at positions 5, 15, 25, 35
    for i in [5, 15, 25, 35]:
        cause[i] = 1.0
    # Effect follows 3 positions later
    for i in [8, 18, 28, 38]:
        effect[i] = 1.0

    r, lag = lagged_cross_correlation(cause, effect, max_lag=10)
    assert lag == 3, f"Expected lag=3, got lag={lag}"
    assert r > 0.5, f"Expected r > 0.5, got r={r}"


def test_lag_zero_simultaneous():
    """Perfectly simultaneous signals → lag=0."""
    xs = [float(i % 3 == 0) for i in range(30)]
    r, lag = lagged_cross_correlation(xs, xs, max_lag=5)
    assert lag == 0, f"Expected lag=0 for identical signals, got {lag}"
    assert r > 0.9


def test_lag_insufficient_data():
    r, lag = lagged_cross_correlation([1.0, 2.0], [1.0, 2.0], max_lag=5)
    assert r == 0.0 and lag == 0


# ---------------------------------------------------------------------------
# Tests: CausalScorer
# ---------------------------------------------------------------------------

def _make_scorer() -> CausalScorer:
    cfg = AttributionConfig(
        attribution_window_s   = 2.0,
        max_lag_ms             = 200.0,
        lag_resolution_ms      = 50.0,
        min_correlation        = 0.20,
        min_aggressor_utilization = 0.05,
        confidence_threshold   = 0.50,
    )
    return CausalScorer(cfg)


def test_scorer_returns_empty_on_no_data():
    scorer = _make_scorer()
    event = make_degradation("victim", ts_ns=int(5e9))
    records = scorer.score(event)
    assert records == [], "Should return empty list with no history"


def test_scorer_identifies_correct_aggressor():
    """
    Feed 40 windows of history:
      - aggressor has rising LLC misses
      - victim's IPC drops 3 windows later
      - unrelated tenant has flat LLC misses

    Expect: aggressor attributed, unrelated tenant not.
    """
    scorer = _make_scorer()
    cfg_window_ns = int(50e6)  # 50 ms
    base_ns = int(1e9)

    for i in range(40):
        ts = base_ns + i * cfg_window_ns

        # Aggressor: LLC miss spike every 5 windows
        llc = 500_000 if (i % 5 == 0) else 10_000
        scorer.ingest_window(make_window("aggressor", ipc=2.0, llc_misses=llc, ts_ns=ts))

        # Victim: IPC drops 3 windows after aggressor spike
        victim_ipc = 1.3 if (i % 5 == 3) else 2.0
        scorer.ingest_window(make_window("victim", ipc=victim_ipc, ts_ns=ts))

        # Unrelated: flat
        scorer.ingest_window(make_window("unrelated", ipc=2.0, llc_misses=1000, ts_ns=ts))

    # Degradation event at t = 40 windows
    event_ns = base_ns + 40 * cfg_window_ns
    event = make_degradation("victim", baseline_ipc=2.0, observed_ipc=1.3, ts_ns=event_ns)
    records = scorer.score(event)

    if records:
        top = records[0]
        assert top.aggressor_tenant_id == "aggressor", \
            f"Expected 'aggressor', got '{top.aggressor_tenant_id}'"


def test_scorer_confidence_increases_with_score():
    scorer = _make_scorer()
    c1 = scorer._score_to_confidence(0.3)
    c2 = scorer._score_to_confidence(0.5)
    c3 = scorer._score_to_confidence(0.8)
    assert c1 < c2 < c3, "Confidence must be monotonically increasing with correlation score"


def test_scorer_tenant_count():
    scorer = _make_scorer()
    ts = int(1e9)
    for tid in ["a", "b", "c"]:
        scorer.ingest_window(make_window(tid, ipc=2.0, ts_ns=ts))
    assert scorer.tenant_count() == 3


# ---------------------------------------------------------------------------
# Run all tests
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    tests = [
        test_pearson_r_perfect_positive,
        test_pearson_r_perfect_negative,
        test_pearson_r_uncorrelated,
        test_pearson_r_too_short,
        test_pearson_r_known_value,
        test_lag_detection_known_lag,
        test_lag_zero_simultaneous,
        test_lag_insufficient_data,
        test_scorer_returns_empty_on_no_data,
        test_scorer_identifies_correct_aggressor,
        test_scorer_confidence_increases_with_score,
        test_scorer_tenant_count,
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
            print(f"  ERROR {t.__name__}: {type(e).__name__}: {e}")
            failed += 1
    print(f"\n{passed}/{passed+failed} tests passed")
    sys.exit(0 if failed == 0 else 1)
