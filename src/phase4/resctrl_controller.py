"""
phase4/resctrl_controller.py
-----------------------------
Phase 4 Task 1: Intel RDT (CAT + MBA) enforcement via the resctrl filesystem.

Manages CLOS (Class of Service) groups for each tenant, applies:
  - CAT: LLC way bitmask partitioning
  - MBA: Memory bandwidth throttle percentage

resctrl filesystem layout:
  /sys/fs/resctrl/
    ├── info/
    │   ├── L3/           (CAT capabilities)
    │   └── MB/           (MBA capabilities)
    ├── schemata           (default CLOS)
    └── hpc_tenant_A/     (per-tenant CLOS)
        ├── schemata
        ├── cpus
        └── tasks

Design notes:
  - Reads available LLC ways and MBA throttle steps at init
  - Keeps a CLOS group per tenant; creates on first use, removes on cleanup
  - MBA throttle is applied as a percentage of peak bandwidth
  - CAT way assignment ensures victim always has a reserved minimum
  - Reconfiguration latency: < 100 µs (hardware register write via sysfs)
"""

from __future__ import annotations
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import sys
sys.path.insert(0, str(Path(__file__).parent.parent))
from common.config import EnforcementConfig
from common.utils import setup_logging

log = setup_logging()


# ---------------------------------------------------------------------------
# System capability detection
# ---------------------------------------------------------------------------

@dataclass
class RDTCapabilities:
    available:          bool
    cat_available:      bool
    mba_available:      bool
    num_llc_ways:       int     # Total LLC ways available to partition
    llc_way_size_kb:    int     # Size of one LLC way in KB
    num_clos_groups:    int     # Max CLOS groups (typically 4–16)
    mba_min_pct:        int     # Minimum MBA throttle percentage
    mba_bandwidth_mode: bool    # True = MB mode (MB/s), False = percentage mode
    num_sockets:        int


def detect_rdt_capabilities(resctrl_mount: str = "/sys/fs/resctrl") -> RDTCapabilities:
    """Probe the resctrl filesystem and return Intel RDT hardware capabilities."""
    base = Path(resctrl_mount)

    if not base.exists():
        return RDTCapabilities(
            available=False, cat_available=False, mba_available=False,
            num_llc_ways=0, llc_way_size_kb=0, num_clos_groups=0,
            mba_min_pct=100, mba_bandwidth_mode=False, num_sockets=1
        )

    cat_info = base / "info" / "L3"
    mba_info = base / "info" / "MB"

    cat_available = cat_info.exists()
    mba_available = mba_info.exists()

    num_ways = 0
    way_kb   = 0
    num_clos = 0

    if cat_available:
        try:
            # num_closids = number of CLOS groups
            num_clos = int((cat_info / "num_closids").read_text().strip())
            # cbm_mask: bitmask of all ways, e.g. "3ff" for 10 ways
            cbm_mask = int((cat_info / "cbm_mask").read_text().strip(), 16)
            num_ways = bin(cbm_mask).count("1")
            # min_cbm_bits: minimum contiguous ways per CLOS
        except (FileNotFoundError, ValueError):
            pass
        # LLC way size from /sys/devices/system/cpu/cpu0/cache/index3/size
        try:
            llc_size = (Path("/sys/devices/system/cpu/cpu0/cache/index3/size")
                        .read_text().strip())
            total_kb = int(llc_size[:-1]) if llc_size.endswith("K") else int(llc_size[:-1]) * 1024
            way_kb = total_kb // max(num_ways, 1)
        except (FileNotFoundError, ValueError):
            pass

    mba_min = 10
    mba_bw_mode = False
    if mba_available:
        try:
            mba_min = int((mba_info / "min_bandwidth").read_text().strip())
            bw_mode = (mba_info / "bandwidth_mode").read_text().strip()
            mba_bw_mode = (bw_mode == "True")
        except (FileNotFoundError, ValueError):
            pass

    # Count sockets from topology
    num_sockets = len(list(Path("/sys/devices/system/node").glob("node*"))) \
        if Path("/sys/devices/system/node").exists() else 1

    return RDTCapabilities(
        available          = True,
        cat_available      = cat_available,
        mba_available      = mba_available,
        num_llc_ways       = num_ways,
        llc_way_size_kb    = way_kb,
        num_clos_groups    = num_clos,
        mba_min_pct        = mba_min,
        mba_bandwidth_mode = mba_bw_mode,
        num_sockets        = num_sockets,
    )


# ---------------------------------------------------------------------------
# CLOS group manager
# ---------------------------------------------------------------------------

@dataclass
class CLOSGroup:
    tenant_id:  str
    path:       Path
    llc_ways:   int     # Current LLC way count
    mba_pct:    int     # Current MBA percentage (100 = no throttle)
    pids:       set[int] = field(default_factory=set)


class ResctrlController:
    """
    Manages CLOS groups in the resctrl filesystem.

    Each tenant gets one CLOS group. The controller can:
      - Create / destroy CLOS groups
      - Apply CAT way mask changes
      - Apply MBA throttle changes
      - Assign PIDs to CLOS groups

    All operations are synchronous (sysfs write latency < 100 µs).
    """

    CLOS_PREFIX = "lance_"

    def __init__(self, cfg: EnforcementConfig) -> None:
        self._cfg  = cfg
        self._root = Path(cfg.resctrl_mount)
        self._cap  = detect_rdt_capabilities(cfg.resctrl_mount)
        self._clos: dict[str, CLOSGroup] = {}   # tenant_id → CLOSGroup

        if not self._cap.available:
            log.warning("resctrl not available — enforcement disabled")
        else:
            log.info("RDT capabilities",
                     cat=self._cap.cat_available,
                     mba=self._cap.mba_available,
                     ways=self._cap.num_llc_ways,
                     clos_groups=self._cap.num_clos_groups)

    @property
    def available(self) -> bool:
        return self._cap.available

    # ----------------------------------------------------------------- CLOS

    def ensure_clos(self, tenant_id: str) -> Optional[CLOSGroup]:
        """Create a CLOS group for tenant if it doesn't exist."""
        if not self._cap.available:
            return None
        if tenant_id in self._clos:
            return self._clos[tenant_id]

        clos_name = f"{self.CLOS_PREFIX}{tenant_id.replace('/', '_')}"
        clos_path = self._root / clos_name

        try:
            clos_path.mkdir(exist_ok=True)
            # Initialize with full allocation (no throttle)
            group = CLOSGroup(
                tenant_id = tenant_id,
                path      = clos_path,
                llc_ways  = self._cap.num_llc_ways,
                mba_pct   = 100,
            )
            self._clos[tenant_id] = group
            log.debug("Created CLOS group", tenant=tenant_id, path=str(clos_path))
            return group
        except PermissionError as e:
            log.error("Cannot create CLOS group (need root)", error=str(e))
            return None
        except OSError as e:
            log.error("CLOS group creation failed", tenant=tenant_id, error=str(e))
            return None

    def destroy_clos(self, tenant_id: str) -> None:
        """Remove a tenant's CLOS group, migrating its tasks back to the root group."""
        if tenant_id not in self._clos:
            return
        group = self._clos.pop(tenant_id)
        try:
            # Move tasks back to root CLOS before removing
            tasks_file = group.path / "tasks"
            if tasks_file.exists():
                root_tasks = self._root / "tasks"
                for pid in group.pids:
                    try:
                        root_tasks.write_text(str(pid))
                    except OSError:
                        pass
            group.path.rmdir()
            log.debug("Removed CLOS group", tenant=tenant_id)
        except OSError as e:
            log.warning("CLOS cleanup failed", tenant=tenant_id, error=str(e))

    def assign_pid(self, tenant_id: str, pid: int) -> bool:
        """Assign a process to a tenant's CLOS group."""
        group = self.ensure_clos(tenant_id)
        if not group:
            return False
        try:
            (group.path / "tasks").write_text(str(pid))
            group.pids.add(pid)
            return True
        except OSError as e:
            log.warning("PID assignment failed",
                        tenant=tenant_id, pid=pid, error=str(e))
            return False

    # ------------------------------------------------------------------ CAT

    def set_llc_ways(self, tenant_id: str, num_ways: int) -> bool:
        """
        Set the number of LLC ways allocated to tenant_id.

        Ways are assigned contiguously from bit 0 of the CBM mask.
        Minimum: cfg.cat_min_ways  Maximum: num_llc_ways
        """
        if not self._cap.cat_available:
            return False

        group = self.ensure_clos(tenant_id)
        if not group:
            return False

        num_ways = max(self._cfg.cat_min_ways,
                       min(num_ways, self._cap.num_llc_ways))
        cbm_mask = (1 << num_ways) - 1   # e.g. 4 ways → 0b1111 = 0xf

        # Write schemata: "L3:0=<mask>;1=<mask>" for each socket
        schemata_lines = []
        for sock in range(self._cap.num_sockets):
            schemata_lines.append(f"L3:{sock}={cbm_mask:#x}")
        schemata = "\n".join(schemata_lines) + "\n"

        try:
            (group.path / "schemata").write_text(schemata)
            group.llc_ways = num_ways
            log.debug("CAT updated",
                      tenant=tenant_id, ways=num_ways, mask=f"{cbm_mask:#x}")
            return True
        except OSError as e:
            log.warning("CAT schemata write failed",
                        tenant=tenant_id, error=str(e))
            return False

    def get_llc_ways(self, tenant_id: str) -> int:
        """Return the current LLC way count allocated to tenant_id."""
        if tenant_id in self._clos:
            return self._clos[tenant_id].llc_ways
        return self._cap.num_llc_ways

    # ------------------------------------------------------------------ MBA

    def set_mba_throttle(self, tenant_id: str, bandwidth_pct: int) -> bool:
        """
        Throttle tenant_id's memory bandwidth to bandwidth_pct % of peak.
        100 = no throttle, 10 = minimum (cfg.mba_min_throttle_pct).
        """
        if not self._cap.mba_available:
            return False

        group = self.ensure_clos(tenant_id)
        if not group:
            return False

        bandwidth_pct = max(self._cfg.mba_min_throttle_pct,
                            min(bandwidth_pct, 100))

        # Round down to nearest MBA step (typically 10% granularity)
        step = max(self._cap.mba_min_pct, 10)
        bandwidth_pct = (bandwidth_pct // step) * step
        bandwidth_pct = max(bandwidth_pct, self._cap.mba_min_pct)

        schemata_lines = []
        for sock in range(self._cap.num_sockets):
            schemata_lines.append(f"MB:{sock}={bandwidth_pct}")
        schemata = "\n".join(schemata_lines) + "\n"

        try:
            (group.path / "schemata").write_text(schemata)
            group.mba_pct = bandwidth_pct
            log.info("MBA throttle applied",
                     tenant=tenant_id, bandwidth_pct=bandwidth_pct)
            return True
        except OSError as e:
            log.warning("MBA schemata write failed",
                        tenant=tenant_id, error=str(e))
            return False

    def get_mba_throttle(self, tenant_id: str) -> int:
        """Return the current MBA bandwidth percentage for tenant_id (100 = no throttle)."""
        if tenant_id in self._clos:
            return self._clos[tenant_id].mba_pct
        return 100

    def reset_tenant(self, tenant_id: str) -> None:
        """Remove all throttling from a tenant (full allocation)."""
        self.set_llc_ways(tenant_id, self._cap.num_llc_ways)
        self.set_mba_throttle(tenant_id, 100)
        log.info("Tenant allocation reset", tenant=tenant_id)

    def cleanup_all(self) -> None:
        """Remove all CLOS groups created by this controller."""
        for tid in list(self._clos.keys()):
            self.reset_tenant(tid)
            self.destroy_clos(tid)

    def status(self) -> list[dict]:
        """Return current CLOS allocation status for all managed tenants."""
        return [
            {
                "tenant_id": tid,
                "llc_ways":  g.llc_ways,
                "mba_pct":   g.mba_pct,
                "pid_count": len(g.pids),
            }
            for tid, g in self._clos.items()
        ]
