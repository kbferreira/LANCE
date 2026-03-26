"""
phase4/numa_rebinder.py
------------------------
Phase 4 Task 2: NUMA node rebinding via cgroup cpuset interface.

Migrates a tenant's processes from a congested NUMA node to a less-loaded
one by updating the cpuset.mems and cpuset.cpus of the tenant's cgroup.

This is the highest-impact but highest-cost enforcement action:
  - Reconfiguration takes 10–100 ms (kernel migrates physical pages)
  - Used only when MBA throttle is insufficient or unavailable
  - Auto-reverts after revert_after_s (from EnforcementConfig)

Decision logic:
  1. Find the NUMA node with the lowest remote-access fraction
  2. If the tenant is already there, try the second-best node
  3. Update cpuset.mems to pin tenant to target NUMA node
  4. Optionally update cpuset.cpus to the CPUs local to that node

Cgroup v2 interface:
  /sys/fs/cgroup/hpc/<tenant_id>/
    cpuset.cpus   — allowed CPU set (e.g. "0-23")
    cpuset.mems   — allowed NUMA node set (e.g. "0")

NUMA topology is read from /sys/devices/system/node/.
"""

from __future__ import annotations
import os
import re
import time
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import sys
sys.path.insert(0, str(Path(__file__).parent.parent))
from common.config import EnforcementConfig
from common.utils import setup_logging, get_numa_topology, get_online_cpus

log = setup_logging()


# ---------------------------------------------------------------------------
# NUMA node state (loaded from sysfs)
# ---------------------------------------------------------------------------

@dataclass
class NUMANodeInfo:
    node_id:        int
    cpu_list:       list[int]
    mem_free_kb:    int = 0
    mem_total_kb:   int = 0

    @property
    def mem_pressure(self) -> float:
        """Fraction of memory used (0.0 = empty, 1.0 = full)."""
        if self.mem_total_kb == 0:
            return 0.0
        return 1.0 - (self.mem_free_kb / self.mem_total_kb)


def _cpu_list_str(cpus: list[int]) -> str:
    """Convert [0,1,2,3,8,9] → '0-3,8-9'."""
    if not cpus:
        return ""
    cpus = sorted(cpus)
    ranges = []
    start = prev = cpus[0]
    for c in cpus[1:]:
        if c == prev + 1:
            prev = c
        else:
            ranges.append(f"{start}-{prev}" if start != prev else str(start))
            start = prev = c
    ranges.append(f"{start}-{prev}" if start != prev else str(start))
    return ",".join(ranges)


def load_numa_info() -> dict[int, NUMANodeInfo]:
    """Read NUMA topology and memory stats from sysfs."""
    topo    = get_numa_topology()
    nodes   = {}
    for nid, cpus in topo.items():
        info = NUMANodeInfo(node_id=nid, cpu_list=cpus)
        mem_info_path = Path(f"/sys/devices/system/node/node{nid}/meminfo")
        try:
            for line in mem_info_path.read_text().splitlines():
                if "MemTotal" in line:
                    info.mem_total_kb = int(re.search(r"\d+", line).group())
                elif "MemFree" in line:
                    info.mem_free_kb  = int(re.search(r"\d+", line).group())
        except (FileNotFoundError, AttributeError):
            pass
        nodes[nid] = info
    return nodes


# ---------------------------------------------------------------------------
# Tenant NUMA state tracking
# ---------------------------------------------------------------------------

@dataclass
class TenantNUMAState:
    tenant_id:      str
    current_node:   Optional[int]       # None = not pinned
    original_cpus:  Optional[str]       # Saved before rebind (for revert)
    original_mems:  Optional[str]
    rebind_count:   int = 0
    last_rebind_ns: int = 0


# ---------------------------------------------------------------------------
# Rebinder
# ---------------------------------------------------------------------------

class NUMARebinder:
    """
    Manages NUMA node assignments for tenant cgroups.

    Steps for rebind(tenant_id):
      1. Read current NUMA node pressure
      2. Choose least-loaded node the tenant is NOT currently on
      3. Save current cpuset.cpus + cpuset.mems
      4. Write new cpuset.mems = target_node
      5. Write new cpuset.cpus = CPUs on target_node
      6. Log the rebind for audit trail

    Steps for revert(tenant_id):
      1. Restore saved cpuset.cpus + cpuset.mems
    """

    CGROUP_ROOT = Path("/sys/fs/cgroup")
    HPC_SUBDIR  = "hpc"

    def __init__(self, cfg: EnforcementConfig, dry_run: bool = False) -> None:
        self._cfg     = cfg
        self._dry_run = dry_run
        self._states: dict[str, TenantNUMAState] = {}
        self._numa    = load_numa_info()
        self._last_numa_refresh = time.monotonic()
        self._numa_refresh_interval = 5.0   # seconds

    def _maybe_refresh_numa(self) -> None:
        if time.monotonic() - self._last_numa_refresh > self._numa_refresh_interval:
            self._numa = load_numa_info()
            self._last_numa_refresh = time.monotonic()

    def _cgroup_path(self, tenant_id: str) -> Optional[Path]:
        """Find the cgroup directory for a tenant."""
        # Convention: /sys/fs/cgroup/hpc/<tenant_id>
        candidate = self.CGROUP_ROOT / self.HPC_SUBDIR / tenant_id
        if candidate.exists():
            return candidate
        # Fallback: search for matching dir
        hpc_root = self.CGROUP_ROOT / self.HPC_SUBDIR
        if hpc_root.exists():
            for d in hpc_root.iterdir():
                if d.is_dir() and tenant_id in d.name:
                    return d
        return None

    def _read_cpuset(self, cg: Path, attr: str) -> Optional[str]:
        f = cg / attr
        try:
            return f.read_text().strip()
        except (FileNotFoundError, PermissionError):
            return None

    def _write_cpuset(self, cg: Path, attr: str, value: str) -> bool:
        f = cg / attr
        try:
            f.write_text(value + "\n")
            return True
        except (FileNotFoundError, PermissionError, OSError) as e:
            log.warning("cpuset write failed",
                        path=str(f), value=value, error=str(e))
            return False

    def _choose_target_node(self, current_node: Optional[int]) -> Optional[int]:
        """Return the NUMA node with least memory pressure, excluding current."""
        self._maybe_refresh_numa()
        candidates = [
            (nid, info.mem_pressure)
            for nid, info in self._numa.items()
            if nid != current_node
        ]
        if not candidates:
            return None
        # Choose least-loaded
        candidates.sort(key=lambda x: x[1])
        return candidates[0][0]

    def _current_node(self, tenant_id: str) -> Optional[int]:
        state = self._states.get(tenant_id)
        if state:
            return state.current_node
        return None

    def rebind(self, tenant_id: str) -> bool:
        """
        Rebind tenant to a less-loaded NUMA node.
        Returns True if rebind was applied (or dry-run logged).
        """
        cg = self._cgroup_path(tenant_id)
        if not cg:
            log.warning("Cannot find cgroup for tenant", tenant=tenant_id)
            return False

        current_node = self._current_node(tenant_id)
        target_node  = self._choose_target_node(current_node)
        if target_node is None:
            log.info("No alternative NUMA node available", tenant=tenant_id)
            return False

        target_info = self._numa[target_node]

        if self._dry_run:
            log.info("[DRY-RUN] NUMA rebind",
                     tenant       = tenant_id,
                     from_node    = current_node,
                     to_node      = target_node,
                     target_mem_p = f"{target_info.mem_pressure:.2f}")
            return True

        # Save current cpuset before first rebind
        if tenant_id not in self._states:
            self._states[tenant_id] = TenantNUMAState(
                tenant_id     = tenant_id,
                current_node  = current_node,
                original_cpus = self._read_cpuset(cg, "cpuset.cpus"),
                original_mems = self._read_cpuset(cg, "cpuset.mems"),
            )

        state = self._states[tenant_id]

        # Write new NUMA constraints
        new_mems = str(target_node)
        new_cpus = _cpu_list_str(target_info.cpu_list)

        ok_mems = self._write_cpuset(cg, "cpuset.mems", new_mems)
        ok_cpus = self._write_cpuset(cg, "cpuset.cpus", new_cpus) if new_cpus else True

        if ok_mems or ok_cpus:
            state.current_node  = target_node
            state.rebind_count += 1
            state.last_rebind_ns = time.monotonic_ns()
            log.info("NUMA rebind applied",
                     tenant    = tenant_id,
                     from_node = current_node,
                     to_node   = target_node,
                     cpus      = new_cpus,
                     mems      = new_mems)
            return True
        return False

    def revert(self, tenant_id: str) -> bool:
        """Restore tenant to original NUMA placement."""
        if tenant_id not in self._states:
            return False

        state = self._states[tenant_id]
        if state.original_cpus is None and state.original_mems is None:
            return False

        cg = self._cgroup_path(tenant_id)
        if not cg:
            return False

        if self._dry_run:
            log.info("[DRY-RUN] NUMA revert",
                     tenant   = tenant_id,
                     to_cpus  = state.original_cpus,
                     to_mems  = state.original_mems)
            return True

        ok = True
        if state.original_mems:
            ok &= self._write_cpuset(cg, "cpuset.mems", state.original_mems)
        if state.original_cpus:
            ok &= self._write_cpuset(cg, "cpuset.cpus", state.original_cpus)

        state.current_node = None
        log.info("NUMA revert applied", tenant=tenant_id, ok=ok)
        return ok

    def status(self) -> list[dict]:
        """Return current NUMA binding state for all managed tenants."""
        self._maybe_refresh_numa()
        return [
            {
                "tenant_id":      s.tenant_id,
                "current_node":   s.current_node,
                "rebind_count":   s.rebind_count,
                "node_pressures": {
                    nid: f"{info.mem_pressure:.2f}"
                    for nid, info in self._numa.items()
                },
            }
            for s in self._states.values()
        ]
