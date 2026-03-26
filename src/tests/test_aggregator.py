"""
tests/test_aggregator.py
-------------------------
Unit tests for phase3/aggregator.py.

Tests:
  - AlignmentBuffer emits merged window when all expected nodes report
  - AlignmentBuffer handles straggler timeout correctly
  - ClusterTenantWindow merge_node_window accumulates correctly
  - AlignmentBuffer correctly handles partial node reporting
  - Synced timestamp alignment bucketing works within tolerance
"""

import sys
import time
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from phase3.aggregator import AlignmentBuffer, ClusterTenantWindow
from common.models import TenantWindow


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

WINDOW_NS = int(100e6)   # 100 ms cluster window


def make_window(tenant_id: str, node_id: int, ts_ns: int,
                ipc: float = 2.0, llc_misses: int = 1000) -> TenantWindow:
    w = TenantWindow(
        tenant_id       = tenant_id,
        node_id         = node_id,
        window_start_ns = ts_ns,
        window_end_ns   = ts_ns + int(50e6),
    )
    cycles = 1_000_000
    w.instructions = int(ipc * cycles)
    w.cycles       = cycles
    w.llc_misses   = llc_misses
    return w


# ---------------------------------------------------------------------------
# ClusterTenantWindow
# ---------------------------------------------------------------------------

def test_cluster_window_merge_accumulates():
    cw = ClusterTenantWindow(
        tenant_id       = "t1",
        window_start_ns = 0,
        window_end_ns   = WINDOW_NS,
    )
    w1 = make_window("t1", 0, 0, ipc=2.0, llc_misses=500)
    w2 = make_window("t1", 1, 0, ipc=3.0, llc_misses=700)

    cw.merge_node_window(w1)
    cw.merge_node_window(w2)

    assert cw.node_count == 2
    assert cw.total_llc_misses == 1200
    assert cw.total_instructions == w1.instructions + w2.instructions
    assert len(cw.per_node_ipc) == 2


def test_cluster_window_mean_ipc():
    cw = ClusterTenantWindow("t1", 0, WINDOW_NS)
    w = make_window("t1", 0, 0, ipc=2.0)
    cw.merge_node_window(w)
    assert abs(cw.mean_ipc - 2.0) < 0.01


def test_cluster_window_ipc_variance():
    cw = ClusterTenantWindow("t1", 0, WINDOW_NS)
    for ipc in [1.0, 2.0, 3.0, 4.0]:
        w = make_window("t1", 0, 0, ipc=ipc)
        cw.merge_node_window(w)
    assert cw.ipc_variance > 0


# ---------------------------------------------------------------------------
# AlignmentBuffer: emit on all-nodes reported
# ---------------------------------------------------------------------------

def test_emit_when_all_nodes_report():
    """Buffer should emit merged window as soon as all expected nodes reported."""
    emitted = []
    buf = AlignmentBuffer(
        cluster_window_ns   = WINDOW_NS,
        expected_nodes      = {0, 1},
        tolerance_ns        = int(0.5e6),  # 0.5 ms
        straggler_timeout_s = 10.0,
        on_merged           = emitted.append,
    )

    ts = int(1e9)
    buf.ingest(0, ts, make_window("t1", 0, ts))
    assert len(emitted) == 0, "Should not emit with only 1/2 nodes"

    buf.ingest(1, ts, make_window("t1", 1, ts))
    assert len(emitted) == 1, f"Should emit after second node reports, got {len(emitted)}"
    assert emitted[0].node_count == 2


def test_emit_multiple_tenants():
    """Window with 2 tenants on 2 nodes should produce 2 cluster windows."""
    emitted = []
    buf = AlignmentBuffer(
        cluster_window_ns   = WINDOW_NS,
        expected_nodes      = {0, 1},
        tolerance_ns        = int(0.5e6),
        straggler_timeout_s = 10.0,
        on_merged           = emitted.append,
    )

    ts = int(1e9)
    buf.ingest(0, ts, make_window("t1", 0, ts))
    buf.ingest(0, ts, make_window("t2", 0, ts))
    buf.ingest(1, ts, make_window("t1", 1, ts))
    buf.ingest(1, ts, make_window("t2", 1, ts))

    tenant_ids = {e.tenant_id for e in emitted}
    assert "t1" in tenant_ids and "t2" in tenant_ids, f"Got: {tenant_ids}"


def test_straggler_timeout():
    """Buffer should emit with partial node data after straggler timeout."""
    emitted = []
    buf = AlignmentBuffer(
        cluster_window_ns   = WINDOW_NS,
        expected_nodes      = {0, 1, 2},
        tolerance_ns        = int(0.5e6),
        straggler_timeout_s = 0.2,   # 200 ms timeout for test speed
        on_merged           = emitted.append,
    )

    ts = int(1e9)
    # Only node 0 reports; nodes 1 and 2 are stragglers
    buf.ingest(0, ts, make_window("t1", 0, ts))

    # Wait for straggler timeout
    deadline = time.monotonic() + 1.0
    while not emitted and time.monotonic() < deadline:
        time.sleep(0.05)

    assert len(emitted) >= 1, "Should emit after straggler timeout"
    # Only node 0's data
    assert emitted[0].node_count == 1


def test_separate_time_windows_do_not_merge():
    """Windows with different timestamps should produce separate merged windows."""
    emitted = []
    buf = AlignmentBuffer(
        cluster_window_ns   = WINDOW_NS,
        expected_nodes      = {0, 1},
        tolerance_ns        = int(0.5e6),
        straggler_timeout_s = 10.0,
        on_merged           = emitted.append,
    )

    ts1 = int(1e9)
    ts2 = ts1 + WINDOW_NS    # Different window period

    # First window period
    buf.ingest(0, ts1, make_window("t1", 0, ts1))
    buf.ingest(1, ts1, make_window("t1", 1, ts1))

    # Second window period
    buf.ingest(0, ts2, make_window("t1", 0, ts2))
    buf.ingest(1, ts2, make_window("t1", 1, ts2))

    assert len(emitted) == 2, f"Expected 2 separate merged windows, got {len(emitted)}"


def test_alignment_within_tolerance():
    """
    Nodes reporting at timestamps within tolerance of each other should
    be treated as the same window.
    """
    emitted = []
    buf = AlignmentBuffer(
        cluster_window_ns   = WINDOW_NS,
        expected_nodes      = {0, 1},
        tolerance_ns        = int(10e6),   # 10 ms tolerance
        straggler_timeout_s = 10.0,
        on_merged           = emitted.append,
    )

    ts0 = int(1e9)
    ts1 = ts0 + int(5e6)   # 5 ms jitter — within tolerance and same window bucket

    buf.ingest(0, ts0, make_window("t1", 0, ts0))
    buf.ingest(1, ts1, make_window("t1", 1, ts1))

    # Both should end up in the same cluster window
    assert len(emitted) == 1, (
        f"Timestamps within tolerance should merge into one window, got {len(emitted)}"
    )


# ---------------------------------------------------------------------------
# Run all tests
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    tests = [
        test_cluster_window_merge_accumulates,
        test_cluster_window_mean_ipc,
        test_cluster_window_ipc_variance,
        test_emit_when_all_nodes_report,
        test_emit_multiple_tenants,
        test_straggler_timeout,
        test_separate_time_windows_do_not_merge,
        test_alignment_within_tolerance,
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
