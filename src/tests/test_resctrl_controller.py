"""
tests/test_resctrl_controller.py
----------------------------------
Unit tests for phase4/resctrl_controller.py.

These tests operate on a mock resctrl filesystem subtree under /tmp
so they can run without root or actual Intel RDT hardware.
"""

import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from phase4.resctrl_controller import (
    ResctrlController, RDTCapabilities, detect_rdt_capabilities
)
from common.config import EnforcementConfig


# ---------------------------------------------------------------------------
# Mock resctrl filesystem
# ---------------------------------------------------------------------------

def make_mock_resctrl(tmp_path: Path) -> Path:
    """
    Build a minimal mock /sys/fs/resctrl subtree that looks like Intel RDT.
    Structure:
      /tmp/.../resctrl/
        info/
          L3/
            num_closids  → "16"
            cbm_mask     → "3ff"     (10 ways)
            min_cbm_bits → "1"
          MB/
            bandwidth_mode → "False"
            min_bandwidth  → "10"
        schemata         → (default CLOS)
        tasks
    """
    root = tmp_path / "resctrl"
    (root / "info" / "L3").mkdir(parents=True)
    (root / "info" / "MB").mkdir(parents=True)
    (root / "info" / "L3_MON").mkdir(parents=True)

    (root / "info" / "L3" / "num_closids").write_text("16")
    (root / "info" / "L3" / "cbm_mask").write_text("3ff")
    (root / "info" / "L3" / "min_cbm_bits").write_text("1")

    (root / "info" / "MB" / "bandwidth_mode").write_text("False")
    (root / "info" / "MB" / "min_bandwidth").write_text("10")

    (root / "schemata").write_text("L3:0=3ff\nMB:0=100\n")
    (root / "tasks").write_text("")
    return root


def make_mock_cfg(resctrl_path: str) -> EnforcementConfig:
    cfg = EnforcementConfig(
        resctrl_mount       = resctrl_path,
        cat_min_ways        = 2,
        mba_min_throttle_pct = 10,
        mba_max_throttle_pct = 90,
    )
    return cfg


# ---------------------------------------------------------------------------
# Tests: detect_rdt_capabilities
# ---------------------------------------------------------------------------

def test_detect_capabilities_on_mock():
    with tempfile.TemporaryDirectory() as tmp:
        root = make_mock_resctrl(Path(tmp))
        cap = detect_rdt_capabilities(str(root))
        assert cap.available,       "available should be True"
        assert cap.cat_available,   "CAT should be detected"
        assert cap.mba_available,   "MBA should be detected"
        assert cap.num_llc_ways == 10, f"Expected 10 ways, got {cap.num_llc_ways}"
        assert cap.num_clos_groups == 16
        assert cap.mba_min_pct == 10


def test_detect_capabilities_no_resctrl():
    cap = detect_rdt_capabilities("/nonexistent/resctrl")
    assert not cap.available
    assert not cap.cat_available
    assert not cap.mba_available


# ---------------------------------------------------------------------------
# Tests: CLOS group creation and destruction
# ---------------------------------------------------------------------------

def test_ensure_clos_creates_directory():
    with tempfile.TemporaryDirectory() as tmp:
        root = make_mock_resctrl(Path(tmp))
        cfg = make_mock_cfg(str(root))
        ctrl = ResctrlController(cfg)

        group = ctrl.ensure_clos("tenant_a")
        assert group is not None
        assert group.path.exists(), "CLOS directory should be created"
        assert group.tenant_id == "tenant_a"
        assert group.llc_ways == 10    # full allocation by default
        assert group.mba_pct  == 100


def test_ensure_clos_idempotent():
    with tempfile.TemporaryDirectory() as tmp:
        root = make_mock_resctrl(Path(tmp))
        cfg  = make_mock_cfg(str(root))
        ctrl = ResctrlController(cfg)

        g1 = ctrl.ensure_clos("tenant_a")
        g2 = ctrl.ensure_clos("tenant_a")
        assert g1 is g2, "ensure_clos should return same object on second call"


def test_destroy_clos_removes_directory():
    with tempfile.TemporaryDirectory() as tmp:
        root = make_mock_resctrl(Path(tmp))
        cfg  = make_mock_cfg(str(root))
        ctrl = ResctrlController(cfg)

        group = ctrl.ensure_clos("tenant_b")
        clos_path = group.path
        assert clos_path.exists()

        ctrl.destroy_clos("tenant_b")
        assert not clos_path.exists(), "CLOS directory should be removed"
        assert "tenant_b" not in ctrl._clos


# ---------------------------------------------------------------------------
# Tests: CAT way allocation
# ---------------------------------------------------------------------------

def test_set_llc_ways_writes_schemata():
    with tempfile.TemporaryDirectory() as tmp:
        root = make_mock_resctrl(Path(tmp))
        # Pre-create schemata for the CLOS group
        cfg  = make_mock_cfg(str(root))
        ctrl = ResctrlController(cfg)

        group = ctrl.ensure_clos("tenant_c")
        # Write schemata stub so controller can write to it
        (group.path / "schemata").write_text("L3:0=3ff\n")

        ok = ctrl.set_llc_ways("tenant_c", 4)
        assert ok
        assert group.llc_ways == 4

        schemata = (group.path / "schemata").read_text()
        assert "L3:0=0xf" in schemata, f"Expected L3:0=0xf in schemata, got: {schemata!r}"


def test_set_llc_ways_respects_minimum():
    with tempfile.TemporaryDirectory() as tmp:
        root = make_mock_resctrl(Path(tmp))
        cfg  = make_mock_cfg(str(root))
        cfg.cat_min_ways = 3
        ctrl = ResctrlController(cfg)

        group = ctrl.ensure_clos("tenant_d")
        (group.path / "schemata").write_text("L3:0=3ff\n")

        ok = ctrl.set_llc_ways("tenant_d", 1)  # Below minimum
        assert ok
        assert group.llc_ways == 3, f"Should be clamped to minimum 3, got {group.llc_ways}"


# ---------------------------------------------------------------------------
# Tests: MBA throttle
# ---------------------------------------------------------------------------

def test_set_mba_throttle_writes_schemata():
    with tempfile.TemporaryDirectory() as tmp:
        root = make_mock_resctrl(Path(tmp))
        cfg  = make_mock_cfg(str(root))
        ctrl = ResctrlController(cfg)

        group = ctrl.ensure_clos("tenant_e")
        (group.path / "schemata").write_text("MB:0=100\n")

        ok = ctrl.set_mba_throttle("tenant_e", 50)
        assert ok
        assert group.mba_pct == 50

        schemata = (group.path / "schemata").read_text()
        assert "MB:0=50" in schemata, f"Expected MB:0=50 in schemata: {schemata!r}"


def test_set_mba_throttle_respects_floor():
    with tempfile.TemporaryDirectory() as tmp:
        root = make_mock_resctrl(Path(tmp))
        cfg  = make_mock_cfg(str(root))
        ctrl = ResctrlController(cfg)

        group = ctrl.ensure_clos("tenant_f")
        (group.path / "schemata").write_text("MB:0=100\n")

        ok = ctrl.set_mba_throttle("tenant_f", 3)  # Below min_bandwidth=10
        assert ok
        assert group.mba_pct >= 10, f"MBA should be >= 10%, got {group.mba_pct}"


def test_reset_tenant_restores_full_allocation():
    with tempfile.TemporaryDirectory() as tmp:
        root = make_mock_resctrl(Path(tmp))
        cfg  = make_mock_cfg(str(root))
        ctrl = ResctrlController(cfg)

        group = ctrl.ensure_clos("tenant_g")
        (group.path / "schemata").write_text("L3:0=3ff\nMB:0=100\n")

        ctrl.set_mba_throttle("tenant_g", 30)
        ctrl.set_llc_ways("tenant_g", 4)
        assert group.mba_pct == 30
        assert group.llc_ways == 4

        ctrl.reset_tenant("tenant_g")
        assert group.mba_pct  == 100
        assert group.llc_ways == 10


# ---------------------------------------------------------------------------
# Tests: status()
# ---------------------------------------------------------------------------

def test_status_returns_all_managed_tenants():
    with tempfile.TemporaryDirectory() as tmp:
        root = make_mock_resctrl(Path(tmp))
        cfg  = make_mock_cfg(str(root))
        ctrl = ResctrlController(cfg)

        for tid in ["t1", "t2", "t3"]:
            ctrl.ensure_clos(tid)

        status = ctrl.status()
        tenant_ids = {s["tenant_id"] for s in status}
        assert {"t1", "t2", "t3"}.issubset(tenant_ids)


# ---------------------------------------------------------------------------
# Run all tests
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    tests = [
        test_detect_capabilities_on_mock,
        test_detect_capabilities_no_resctrl,
        test_ensure_clos_creates_directory,
        test_ensure_clos_idempotent,
        test_destroy_clos_removes_directory,
        test_set_llc_ways_writes_schemata,
        test_set_llc_ways_respects_minimum,
        test_set_mba_throttle_writes_schemata,
        test_set_mba_throttle_respects_floor,
        test_reset_tenant_restores_full_allocation,
        test_status_returns_all_managed_tenants,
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
