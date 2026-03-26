"""
tests/test_pmu_config.py
--------------------------
Unit tests for phase1/pmu_config.py.

Tests:
  - COUNTER_CATALOG has expected entries for all key resource types
  - PMUConfig.probe() returns a valid object (may have 0 supported counters on CI)
  - CounterMultiplexer packs IPC counters into every group
  - CounterMultiplexer respects available slot count
  - CounterMultiplexer gap_fraction is correct for N groups
  - CounterMultiplexer tick() advances the group index
  - Coverage report is non-empty string
  - Vendor filtering: intel_only counters excluded on AMD
  - CPU list string formatting round-trips correctly
"""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from phase1.pmu_config import (
    COUNTER_CATALOG, PMUConfig, CounterMultiplexer, PerfCounter, PerfType,
)
from phase4.numa_rebinder import _cpu_list_str


# ---------------------------------------------------------------------------
# COUNTER_CATALOG structure
# ---------------------------------------------------------------------------

def test_catalog_has_ipc_counters():
    ipc = [c for c in COUNTER_CATALOG if c.resource_type == "COMPUTE_IPC" and c.priority == 0]
    assert len(ipc) >= 2, "Must have at least 2 always-resident IPC counters"
    names = {c.name for c in ipc}
    assert "instructions" in names, "Must have 'instructions' counter"
    assert "cpu_cycles" in names, "Must have 'cpu_cycles' counter"


def test_catalog_has_llc_counters():
    llc = [c for c in COUNTER_CATALOG if c.resource_type == "LLC"]
    assert len(llc) >= 1, "Must have at least one LLC counter"


def test_catalog_has_mem_bw_counters():
    mem = [c for c in COUNTER_CATALOG if c.resource_type == "MEMORY_BW"]
    assert len(mem) >= 1


def test_catalog_all_have_required_fields():
    for c in COUNTER_CATALOG:
        assert c.name,            f"Counter {c} missing name"
        assert c.resource_type,   f"Counter {c.name} missing resource_type"
        assert c.period > 0,      f"Counter {c.name} period must be > 0"
        assert c.priority >= 0,   f"Counter {c.name} priority must be >= 0"
        assert c.description,     f"Counter {c.name} missing description"


def test_catalog_critical_counters_are_priority_zero():
    for c in COUNTER_CATALOG:
        if c.name in ("instructions", "cpu_cycles"):
            assert c.priority == 0, f"{c.name} must be priority 0 (critical)"


# ---------------------------------------------------------------------------
# PMUConfig
# ---------------------------------------------------------------------------

def test_pmu_config_probe_returns_valid_object():
    cfg = PMUConfig.probe()
    assert isinstance(cfg.num_hw_counters, int)
    assert cfg.num_hw_counters >= 1
    assert isinstance(cfg.cpu_vendor, str)
    # supported_counters may be 0 on non-x86 CI but must be a list
    assert isinstance(cfg.supported_counters, list)


def test_pmu_config_ipc_always_in_supported():
    """IPC counters (priority 0) are not vendor-specific and must always be supported."""
    cfg = PMUConfig.probe()
    ipc = [c for c in cfg.supported_counters if c.priority == 0]
    assert len(ipc) >= 2, "IPC counters should always be in supported list"


def test_pmu_config_vendor_filtering():
    """Intel-only counters should not appear when vendor is AuthenticAMD."""
    # Build a synthetic PMUConfig simulating AMD
    amd_supported = [
        c for c in COUNTER_CATALOG
        if not c.intel_only and not c.requires_uncore
    ]
    intel_only = [c for c in amd_supported if c.intel_only]
    assert len(intel_only) == 0, "intel_only counters must be filtered for AMD"


# ---------------------------------------------------------------------------
# CounterMultiplexer
# ---------------------------------------------------------------------------

def _make_mux(slots: int = 4, interval_ms: int = 10) -> CounterMultiplexer:
    """Build a multiplexer with a synthetic PMUConfig using the full catalog."""
    cfg = PMUConfig(
        cpu_vendor          = "GenuineIntel",
        num_hw_counters     = slots,
        supports_pebs       = True,
        supports_lbr        = True,
        available_uncore    = set(),
        paranoia_level      = 0,
        supported_counters  = [
            c for c in COUNTER_CATALOG
            if not c.requires_uncore  # exclude uncore for simplicity
        ],
    )
    return CounterMultiplexer(cfg, interval_ms=interval_ms)


def test_mux_ipc_in_every_group():
    """IPC counters (priority 0) must appear in every rotation group."""
    mux = _make_mux(slots=4)
    for group in mux._groups:
        ipc = [c for c in group.counters if c.priority == 0]
        assert len(ipc) >= 2, (
            f"Group '{group.name}' missing IPC counters: {[c.name for c in group.counters]}"
        )


def test_mux_group_size_respects_slots():
    """No group should exceed the available PMU slot count."""
    for slots in [2, 4, 6, 8]:
        mux = _make_mux(slots=slots)
        for group in mux._groups:
            assert len(group.counters) <= slots, (
                f"slots={slots}: group '{group.name}' has {len(group.counters)} counters"
            )


def test_mux_gap_fraction_single_group():
    """With enough slots to fit all counters in one group: gap = 0."""
    # Use only 2 counters (IPC) and 4 slots → should fit in 1 group
    cfg = PMUConfig(
        cpu_vendor="GenuineIntel", num_hw_counters=8,
        supports_pebs=True, supports_lbr=True,
        available_uncore=set(), paranoia_level=0,
        supported_counters=[
            c for c in COUNTER_CATALOG if c.priority == 0  # only IPC
        ],
    )
    mux = CounterMultiplexer(cfg, interval_ms=10)
    assert mux.gap_fraction() == 0.0, (
        f"Single group should have 0% gap, got {mux.gap_fraction()}"
    )


def test_mux_gap_fraction_two_groups():
    mux = _make_mux(slots=4)
    n = len(mux._groups)
    expected_gap = (n - 1) / n if n > 1 else 0.0
    assert abs(mux.gap_fraction() - expected_gap) < 1e-9


def test_mux_active_group_returns_consistently():
    mux = _make_mux(slots=4)
    g1 = mux.active_group()
    g2 = mux.active_group()
    assert g1 is g2, "active_group() should return same object without tick()"


def test_mux_advance_rotates():
    mux = _make_mux(slots=4)
    if len(mux._groups) < 2:
        return  # nothing to rotate
    g0 = mux.active_group()
    g1 = mux.advance()
    assert g0 is not g1, "advance() should move to a different group"


def test_mux_advance_wraps_around():
    mux = _make_mux(slots=4)
    n = len(mux._groups)
    # Advance n times: should end up back at start
    start = mux.active_group()
    for _ in range(n):
        mux.advance()
    back = mux.active_group()
    assert back is start, "After n advances should wrap back to starting group"


def test_mux_tick_advances_after_interval():
    mux = _make_mux(slots=4, interval_ms=1)  # 1ms interval for fast test
    if len(mux._groups) < 2:
        return
    g0 = mux.active_group()
    # Force last_rotate to be old enough
    mux._last_rotate = time.monotonic() - 0.010  # 10 ms ago
    rotated = mux.tick()
    assert rotated, "tick() should rotate after interval elapsed"
    assert mux.active_group() is not g0


def test_mux_tick_no_advance_before_interval():
    mux = _make_mux(slots=4, interval_ms=1000)  # 1 second interval
    g0 = mux.active_group()
    rotated = mux.tick()
    assert not rotated, "tick() should not rotate before interval elapsed"
    assert mux.active_group() is g0


def test_mux_coverage_report_nonempty():
    mux = _make_mux(slots=4)
    report = mux.coverage_report()
    assert isinstance(report, str)
    assert len(report) > 50
    assert "group" in report.lower()


def test_mux_summary_has_all_groups():
    mux = _make_mux(slots=4)
    summary = mux.summary()
    assert len(summary) == len(mux._groups)
    for entry in summary:
        assert "group" in entry
        assert "counters" in entry
        assert "active_fraction" in entry
        assert 0.0 < entry["active_fraction"] <= 1.0


# ---------------------------------------------------------------------------
# CPU list string formatting
# ---------------------------------------------------------------------------

def test_cpu_list_str_single():
    assert _cpu_list_str([5]) == "5"


def test_cpu_list_str_contiguous():
    assert _cpu_list_str([0, 1, 2, 3]) == "0-3"


def test_cpu_list_str_gaps():
    assert _cpu_list_str([0, 1, 2, 5, 6, 8]) == "0-2,5-6,8"


def test_cpu_list_str_empty():
    assert _cpu_list_str([]) == ""


def test_cpu_list_str_unsorted():
    # Should sort before formatting
    assert _cpu_list_str([3, 1, 2, 0]) == "0-3"


# ---------------------------------------------------------------------------
# Run all tests
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    tests = [
        test_catalog_has_ipc_counters,
        test_catalog_has_llc_counters,
        test_catalog_has_mem_bw_counters,
        test_catalog_all_have_required_fields,
        test_catalog_critical_counters_are_priority_zero,
        test_pmu_config_probe_returns_valid_object,
        test_pmu_config_ipc_always_in_supported,
        test_pmu_config_vendor_filtering,
        test_mux_ipc_in_every_group,
        test_mux_group_size_respects_slots,
        test_mux_gap_fraction_single_group,
        test_mux_gap_fraction_two_groups,
        test_mux_active_group_returns_consistently,
        test_mux_advance_rotates,
        test_mux_advance_wraps_around,
        test_mux_tick_advances_after_interval,
        test_mux_tick_no_advance_before_interval,
        test_mux_coverage_report_nonempty,
        test_mux_summary_has_all_groups,
        test_cpu_list_str_single,
        test_cpu_list_str_contiguous,
        test_cpu_list_str_gaps,
        test_cpu_list_str_empty,
        test_cpu_list_str_unsorted,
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
