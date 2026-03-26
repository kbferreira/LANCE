"""
tests/test_degradation_detector.py
------------------------------------
Unit tests for phase2/degradation_detector.py.

Tests:
  - WelfordStats produces correct mean, variance, z-score
  - SlidingWindowBaseline evicts old samples correctly
  - DegradationDetector does not fire during warm-up
  - DegradationDetector fires after sustained degradation
  - DegradationDetector does not fire on MPI barrier pattern (very low IPC)
  - DegradationDetector correctly classifies severity levels
  - on_event callback is invoked
"""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from phase2.degradation_detector import WelfordStats, SlidingWindowBaseline, DegradationDetector
from common.config import AttributionConfig
from common.models import TenantWindow, DegradationSeverity


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_window(tenant_id: str = "t1", ipc: float = 2.0,
                ts_ns: int = 0, duration_ms: float = 50.0) -> TenantWindow:
    w = TenantWindow(
        tenant_id       = tenant_id,
        node_id         = 0,
        window_start_ns = ts_ns,
        window_end_ns   = ts_ns + int(duration_ms * 1e6),
    )
    cycles = 1_000_000
    w.instructions = int(ipc * cycles)
    w.cycles       = cycles
    return w


def make_cfg(**kwargs) -> AttributionConfig:
    defaults = dict(
        ipc_baseline_window_s = 2.0,   # short window for tests
        ipc_deviation_sigma   = 2.0,
        min_ipc_drop_fraction = 0.05,
        mpi_barrier_ipc_floor = 0.10,
    )
    defaults.update(kwargs)
    return AttributionConfig(**defaults)


# ---------------------------------------------------------------------------
# WelfordStats
# ---------------------------------------------------------------------------

def test_welford_mean():
    w = WelfordStats()
    for v in [1.0, 2.0, 3.0, 4.0, 5.0]:
        w.update(v)
    assert abs(w.mean - 3.0) < 1e-9


def test_welford_variance():
    w = WelfordStats()
    for v in [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]:
        w.update(v)
    # Population variance = 4.0, sample variance ≈ 4.571
    assert abs(w.variance - 4.571) < 0.01, f"variance={w.variance}"


def test_welford_zscore():
    w = WelfordStats()
    for v in [2.0] * 10:
        w.update(v)
    w.update(4.0)
    z = w.z_score(2.0)
    assert z < 0, "Value at mean should have z close to 0"


def test_welford_single_value():
    w = WelfordStats()
    w.update(5.0)
    assert w.n == 1
    assert w.variance == 0.0
    assert w.std == 0.0


# ---------------------------------------------------------------------------
# SlidingWindowBaseline
# ---------------------------------------------------------------------------

def test_sliding_window_evicts_old():
    win = SlidingWindowBaseline(window_s=1.0)
    now_ns = int(1e9)
    win.add(2.0, now_ns)
    win.add(2.0, now_ns + int(0.5e9))
    win.add(2.0, now_ns + int(2.0e9))  # This should evict the first two
    assert win.count == 1, f"Expected 1 sample after eviction, got {win.count}"


def test_sliding_window_mean():
    win = SlidingWindowBaseline(window_s=60.0)
    base = int(1e9)
    for i, v in enumerate([1.0, 2.0, 3.0, 4.0, 5.0]):
        win.add(v, base + i * int(1e9))
    assert abs(win.mean - 3.0) < 1e-9


def test_sliding_window_zscore_below():
    win = SlidingWindowBaseline(window_s=60.0)
    base = int(1e9)
    # Use slightly varied baseline so std > 0
    import math
    for i in range(20):
        v = 2.0 + 0.1 * math.sin(i)   # small variation
        win.add(v, base + i * int(1e9))
    z = win.z_score(0.5)   # well below mean of ~2.0
    assert z < 0, f"IPC well below mean should yield negative z, got {z}"


# ---------------------------------------------------------------------------
# DegradationDetector
# ---------------------------------------------------------------------------

def _warmup(detector, tenant_id, n, ipc=2.0):
    """Feed n windows at a slightly varied IPC to warm up the baseline (std > 0)."""
    import math
    base_ns = int(1e9)
    for i in range(n):
        # Small sinusoidal variation so std > 0 for z-score detection
        varied_ipc = ipc * (1.0 + 0.05 * math.sin(i))
        w = make_window(tenant_id=tenant_id, ipc=varied_ipc, ts_ns=base_ns + i * int(50e6))
        detector.ingest(w)


def test_no_event_during_warmup():
    cfg = make_cfg()
    det = DegradationDetector(cfg)
    fired = []
    det.on_event = fired.append

    # Feed fewer than MIN_BASELINE_SAMPLES windows
    for i in range(5):
        det.ingest(make_window(ipc=0.5, ts_ns=i * int(50e6)))

    assert len(fired) == 0, "Should not fire during warm-up"


def test_fires_after_sustained_degradation():
    cfg = make_cfg(ipc_baseline_window_s=5.0, ipc_deviation_sigma=1.5)
    det = DegradationDetector(cfg)
    fired = []
    det.on_event = fired.append

    # Warm up with 20 stable windows, using contiguous timestamps
    _warmup(det, "t1", 20, ipc=2.0)

    # Feed degraded windows immediately after warmup (contiguous timestamps)
    # _warmup uses base_ns = int(1e9) and 50ms steps, so last ts = 1e9 + 19*50e6
    base_ns = int(1e9) + 20 * int(50e6)
    for i in range(DegradationDetector.BURST_THRESHOLD + 2):
        w = make_window("t1", ipc=0.8, ts_ns=base_ns + i * int(50e6))
        det.ingest(w)

    assert len(fired) >= 1, "Should fire at least one degradation event"


def test_no_fire_on_single_dip():
    """One bad window should not fire (requires burst threshold)."""
    cfg = make_cfg()
    det = DegradationDetector(cfg)
    fired = []
    det.on_event = fired.append

    _warmup(det, "t1", 20, ipc=2.0)

    # Single degraded window
    base_ns = int(25e9)
    det.ingest(make_window("t1", ipc=0.5, ts_ns=base_ns))
    # Immediately recover
    det.ingest(make_window("t1", ipc=2.0, ts_ns=base_ns + int(50e6)))

    assert len(fired) == 0, "Should not fire on single-window dip"


def test_barrier_wait_suppressed():
    """IPC below mpi_barrier_ipc_floor should not trigger degradation."""
    cfg = make_cfg(mpi_barrier_ipc_floor=0.15)
    det = DegradationDetector(cfg)
    fired = []
    det.on_event = fired.append

    _warmup(det, "t1", 20, ipc=2.0)

    # Feed very-low IPC windows (MPI barrier pattern)
    base_ns = int(25e9)
    for i in range(10):
        w = make_window("t1", ipc=0.05, ts_ns=base_ns + i * int(50e6))
        det.ingest(w)

    assert len(fired) == 0, "Barrier wait pattern should be suppressed"


def test_severity_classification():
    cfg = make_cfg()
    det = DegradationDetector(cfg)
    assert det._classify_severity(0.35) == DegradationSeverity.SEVERE
    assert det._classify_severity(0.20) == DegradationSeverity.MODERATE
    assert det._classify_severity(0.07) == DegradationSeverity.MINOR


def test_multiple_tenants_independent():
    """Events for t1 should not affect detector state for t2."""
    cfg = make_cfg()
    det = DegradationDetector(cfg)
    t1_fired = []
    t2_fired = []

    def handler(ev):
        if ev.tenant_id == "t1":
            t1_fired.append(ev)
        else:
            t2_fired.append(ev)

    det.on_event = handler

    _warmup(det, "t1", 20, ipc=2.0)
    _warmup(det, "t2", 20, ipc=2.0)

    # Degrade only t1, using contiguous timestamps
    base_ns = int(1e9) + 20 * int(50e6)
    for i in range(DegradationDetector.BURST_THRESHOLD + 2):
        ts = base_ns + i * int(50e6)
        det.ingest(make_window("t1", ipc=0.8, ts_ns=ts))
        det.ingest(make_window("t2", ipc=2.0, ts_ns=ts))

    assert len(t1_fired) >= 1, "t1 should have fired"
    assert len(t2_fired) == 0, "t2 should not fire"


# ---------------------------------------------------------------------------
# Run all tests
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    tests = [
        test_welford_mean,
        test_welford_variance,
        test_welford_zscore,
        test_welford_single_value,
        test_sliding_window_evicts_old,
        test_sliding_window_mean,
        test_sliding_window_zscore_below,
        test_no_event_during_warmup,
        test_fires_after_sustained_degradation,
        test_no_fire_on_single_dip,
        test_barrier_wait_suppressed,
        test_severity_classification,
        test_multiple_tenants_independent,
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
