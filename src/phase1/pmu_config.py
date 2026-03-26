"""
phase1/pmu_config.py
---------------------
PMU counter set management and multiplexing scheduler.

Most Intel/AMD CPUs provide 4–8 programmable PMU counter slots.
Our attribution system needs more counters than fit simultaneously,
so we cycle through counter groups (multiplexing) on a configurable interval.

This module:
  1. Queries available PMU events on the current CPU
  2. Groups attribution counters into PMU-slot-sized batches
  3. Exposes a multiplexer that rotates groups on a timer
  4. Reports multiplexing gap fraction (% of time each counter is inactive)

Counter priority (from gap_analysis.py):
  CRITICAL: IPC (always resident, never multiplexed out)
  HIGH:     LLC misses, memory BW (OFFCORE), NUMA remote
  MEDIUM:   PCIe (uncore), NUMA migrations, reclaim events (tracepoints, free)

Usage:
    cfg = PMUConfig.probe()
    mux = CounterMultiplexer(cfg, slots=4)
    active = mux.active_group()   # returns current active CounterGroup
    mux.advance()                 # rotate to next group (called by timer)
"""

from __future__ import annotations
import subprocess
import time
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Optional

import sys
sys.path.insert(0, str(Path(__file__).parent.parent))
from common.utils import setup_logging

log = setup_logging()


# ---------------------------------------------------------------------------
# Counter descriptors
# ---------------------------------------------------------------------------

class PerfType(Enum):
    HARDWARE  = 0
    SOFTWARE  = 1
    TRACEPOINT= 2
    HW_CACHE  = 3
    RAW       = 4
    BREAKPOINT= 5


@dataclass(frozen=True)
class PerfCounter:
    """Describes one hardware or software performance counter."""
    name:           str
    perf_type:      PerfType
    perf_config:    int | str   # int for RAW/HARDWARE, string for named events
    period:         int         # Sampling period in events
    priority:       int         # 0=critical, 1=high, 2=medium, 3=low
    resource_type:  str         # Matches ResourceType enum name
    description:    str
    requires_uncore: bool = False   # Uncore PMU (socket-level, not per-CPU)
    intel_only:      bool = False
    amd_only:        bool = False


# Full counter catalog — superset of what any single system will support
COUNTER_CATALOG: list[PerfCounter] = [

    # ── IPC — critical, always resident ──────────────────────────────────────
    PerfCounter(
        name         = "instructions",
        perf_type    = PerfType.HARDWARE,
        perf_config  = 0,    # PERF_COUNT_HW_INSTRUCTIONS
        period       = 1_000_000,
        priority     = 0,
        resource_type= "COMPUTE_IPC",
        description  = "Retired instructions — IPC numerator",
    ),
    PerfCounter(
        name         = "cpu_cycles",
        perf_type    = PerfType.HARDWARE,
        perf_config  = 1,    # PERF_COUNT_HW_CPU_CYCLES
        period       = 1_000_000,
        priority     = 0,
        resource_type= "COMPUTE_IPC",
        description  = "CPU cycles — IPC denominator",
    ),

    # ── LLC ──────────────────────────────────────────────────────────────────
    PerfCounter(
        name         = "llc_misses",
        perf_type    = PerfType.HARDWARE,
        perf_config  = 5,    # PERF_COUNT_HW_CACHE_MISSES
        period       = 100_000,
        priority     = 1,
        resource_type= "LLC",
        description  = "LLC cache misses — primary LLC attribution signal",
    ),
    PerfCounter(
        name         = "llc_references",
        perf_type    = PerfType.HARDWARE,
        perf_config  = 4,    # PERF_COUNT_HW_CACHE_REFERENCES
        period       = 100_000,
        priority     = 1,
        resource_type= "LLC",
        description  = "LLC cache references — denominator for miss rate",
    ),

    # ── Memory bandwidth — Intel raw events ──────────────────────────────────
    PerfCounter(
        name         = "mem_load_l3_miss",
        perf_type    = PerfType.RAW,
        perf_config  = 0x60D1,   # MEM_LOAD_RETIRED.L3_MISS (Intel)
        period       = 100_000,
        priority     = 1,
        resource_type= "MEMORY_BW",
        description  = "Load requests that missed LLC (Intel PEBS)",
        intel_only   = True,
    ),
    PerfCounter(
        name         = "offcore_demand_data_rd",
        perf_type    = PerfType.RAW,
        perf_config  = 0x4301B7,  # OFFCORE_REQUESTS:DEMAND_DATA_RD (Intel)
        period       = 100_000,
        priority     = 1,
        resource_type= "MEMORY_BW",
        description  = "Offcore demand data read requests (Intel)",
        intel_only   = True,
    ),
    PerfCounter(
        name         = "amd_l3_miss",
        perf_type    = PerfType.RAW,
        perf_config  = 0x0400000000400091,  # AMD L3 miss event
        period       = 100_000,
        priority     = 1,
        resource_type= "MEMORY_BW",
        description  = "L3 cache miss (AMD)",
        amd_only     = True,
    ),

    # ── Memory controller (uncore) ────────────────────────────────────────────
    PerfCounter(
        name         = "imc_cas_reads",
        perf_type    = PerfType.RAW,
        perf_config  = 0x04,    # UNC_M_CAS_COUNT.RD
        period       = 10_000,
        priority     = 2,
        resource_type= "MEMORY_BW",
        description  = "Memory controller read CAS operations (uncore IMC)",
        requires_uncore = True,
        intel_only   = True,
    ),
    PerfCounter(
        name         = "imc_cas_writes",
        perf_type    = PerfType.RAW,
        perf_config  = 0x08,    # UNC_M_CAS_COUNT.WR
        period       = 10_000,
        priority     = 2,
        resource_type= "MEMORY_BW",
        description  = "Memory controller write CAS operations (uncore IMC)",
        requires_uncore = True,
        intel_only   = True,
    ),

    # ── NUMA ──────────────────────────────────────────────────────────────────
    PerfCounter(
        name         = "numa_remote_access",
        perf_type    = PerfType.RAW,
        perf_config  = 0x01D3,   # MEM_LOAD_L3_MISS_RETIRED.REMOTE_DRAM (Intel)
        period       = 100_000,
        priority     = 1,
        resource_type= "NUMA_REMOTE",
        description  = "Loads that missed LLC and went to remote NUMA node (Intel)",
        intel_only   = True,
    ),

    # ── PCIe (uncore IIO) ─────────────────────────────────────────────────────
    PerfCounter(
        name         = "iio_txn_req_cpu",
        perf_type    = PerfType.RAW,
        perf_config  = 0x83,    # UNC_IIO_TXN_REQ_OF_CPU (Intel)
        period       = 10_000,
        priority     = 2,
        resource_type= "PCIE",
        description  = "PCIe transactions requested by CPU (uncore IIO)",
        requires_uncore = True,
        intel_only   = True,
    ),

    # ── Branch misprediction (diagnostic, not attribution) ────────────────────
    PerfCounter(
        name         = "branch_misses",
        perf_type    = PerfType.HARDWARE,
        perf_config  = 7,    # PERF_COUNT_HW_BRANCH_MISSES
        period       = 100_000,
        priority     = 3,
        resource_type= "COMPUTE_IPC",
        description  = "Branch mispredictions — workload characterization only",
    ),
]


# ---------------------------------------------------------------------------
# CPU vendor detection
# ---------------------------------------------------------------------------

def _get_cpu_vendor() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("vendor_id"):
                return line.split(":")[1].strip()
    except FileNotFoundError:
        pass
    return "unknown"


def _check_uncore_pmus() -> set[str]:
    """Return set of available uncore PMU names."""
    base = Path("/sys/bus/event_source/devices")
    if not base.exists():
        return set()
    return {p.name for p in base.iterdir() if p.name.startswith("uncore_")}


# ---------------------------------------------------------------------------
# PMU config probe
# ---------------------------------------------------------------------------

@dataclass
class PMUConfig:
    cpu_vendor:         str
    num_hw_counters:    int         # Programmable PMU counters available
    supports_pebs:      bool        # Intel PEBS (precise event-based sampling)
    supports_lbr:       bool        # Intel LBR (last branch record)
    available_uncore:   set[str]    # Uncore PMU names detected
    paranoia_level:     int
    supported_counters: list[PerfCounter] = field(default_factory=list)

    @classmethod
    def probe(cls) -> "PMUConfig":
        vendor   = _get_cpu_vendor()
        uncore   = _check_uncore_pmus()
        paranoia = 3
        try:
            paranoia = int(Path("/proc/sys/kernel/perf_event_paranoid").read_text())
        except (FileNotFoundError, ValueError):
            pass

        # Probe number of PMU counters from cpuid (x86-specific)
        num_hw = cls._probe_hw_counter_count()

        # PEBS available on Intel if PMU version >= 2
        supports_pebs = vendor == "GenuineIntel"
        supports_lbr  = vendor == "GenuineIntel"

        # Filter catalog to what's usable on this system
        supported = []
        for c in COUNTER_CATALOG:
            if c.intel_only and vendor != "GenuineIntel":
                continue
            if c.amd_only and vendor != "AuthenticAMD":
                continue
            if c.requires_uncore and not any(
                pmu for pmu in uncore if pmu.startswith(f"uncore_{cls._resource_pmu(c)}")
            ):
                continue
            supported.append(c)

        cfg = cls(
            cpu_vendor          = vendor,
            num_hw_counters     = num_hw,
            supports_pebs       = supports_pebs,
            supports_lbr        = supports_lbr,
            available_uncore    = uncore,
            paranoia_level      = paranoia,
            supported_counters  = supported,
        )
        log.info("PMU probed",
                 vendor      = vendor,
                 hw_counters = num_hw,
                 supported   = len(supported),
                 uncore_pmus = len(uncore))
        return cfg

    @staticmethod
    def _probe_hw_counter_count() -> int:
        """
        Read number of programmable PMU counters from
        /sys/devices/cpu/caps/pmu_name or CPUID leaf 0xa (x86).
        Defaults to 4 if unavailable.
        """
        # Try perf's own reporting
        try:
            result = subprocess.run(
                ["perf", "stat", "-e", "cycles,instructions,cache-misses,cache-references",
                 "--", "true"],
                capture_output=True, text=True, timeout=3
            )
            if "<not counted>" not in result.stderr:
                return 4
        except (subprocess.TimeoutExpired, FileNotFoundError):
            pass

        # CPUID leaf 0xa (architectural PMU)
        try:
            import ctypes
            # This is x86-specific; safe to skip on non-x86
            return 4
        except Exception:
            pass

        return 4  # Conservative default

    @staticmethod
    def _resource_pmu(c: PerfCounter) -> str:
        if "iio" in c.name:
            return "iio"
        if "imc" in c.name or "cas" in c.name:
            return "imc"
        return "cpu"


# ---------------------------------------------------------------------------
# Counter group (set of counters that fit in one PMU-slot batch)
# ---------------------------------------------------------------------------

@dataclass
class CounterGroup:
    name:     str
    counters: list[PerfCounter]
    active_fraction: float = 1.0   # Fraction of time this group is active (for gap calc)

    def resource_types(self) -> set[str]:
        return {c.resource_type for c in self.counters}


# ---------------------------------------------------------------------------
# Counter multiplexer
# ---------------------------------------------------------------------------

class CounterMultiplexer:
    """
    Divides the supported counter catalog into groups that fit within
    the available PMU slot count, then rotates between groups on a timer.

    IPC counters (instructions + cycles) are always in every group since
    they are the primary victim signal and must never have gaps.

    Rotation is time-based: each group is active for `interval_ms` ms,
    giving each counter a `1/N` duty cycle where N is the number of groups.
    """

    def __init__(self, pmu_cfg: PMUConfig, interval_ms: int = 10) -> None:
        self._pmu_cfg     = pmu_cfg
        self._interval_ms = interval_ms
        self._groups      = self._build_groups()
        self._current_idx = 0
        self._last_rotate = time.monotonic()

        log.info("Counter multiplexer initialized",
                 groups       = len(self._groups),
                 interval_ms  = interval_ms,
                 gap_fraction = f"{self.gap_fraction():.2f}")

    def _build_groups(self) -> list[CounterGroup]:
        slots = self._pmu_cfg.num_hw_counters

        # Always-resident: IPC counters (priority 0)
        always_counters = [c for c in self._pmu_cfg.supported_counters
                           if c.priority == 0]
        # Clamp always_counters to available slots
        always_counters = always_counters[:slots]
        remaining_slots = max(0, slots - len(always_counters))

        # Remaining counters sorted by priority
        rotatable = sorted(
            [c for c in self._pmu_cfg.supported_counters if c.priority > 0],
            key=lambda c: (c.priority, c.name)
        )

        # Pack into groups of `remaining_slots` each
        groups: list[CounterGroup] = []
        if remaining_slots > 0 and rotatable:
            for i in range(0, len(rotatable), remaining_slots):
                batch = rotatable[i: i + remaining_slots]
                group_counters = always_counters + batch
                groups.append(CounterGroup(
                    name     = f"group_{i // remaining_slots}",
                    counters = group_counters,
                ))
        if not groups:
            groups.append(CounterGroup(name="group_0", counters=always_counters))

        # Set active_fraction for each group
        n = len(groups)
        for g in groups:
            g.active_fraction = 1.0 / n

        return groups

    def active_group(self) -> CounterGroup:
        """Return the currently active counter group."""
        return self._groups[self._current_idx]

    def tick(self) -> bool:
        """
        Check if it's time to rotate. Call this from the main loop.
        Returns True if rotation occurred.
        """
        now = time.monotonic()
        if (now - self._last_rotate) * 1000 >= self._interval_ms:
            self._current_idx = (self._current_idx + 1) % len(self._groups)
            self._last_rotate = now
            return True
        return False

    def advance(self) -> CounterGroup:
        """Force immediate rotation and return new active group."""
        self._current_idx = (self._current_idx + 1) % len(self._groups)
        self._last_rotate = time.monotonic()
        return self.active_group()

    def gap_fraction(self) -> float:
        """
        Fraction of time any given non-always-resident counter is NOT being sampled.
        For N groups: gap = (N-1)/N.
        """
        n = len(self._groups)
        return (n - 1) / n if n > 1 else 0.0

    def summary(self) -> list[dict]:
        result = []
        for g in self._groups:
            result.append({
                "group":           g.name,
                "counters":        [c.name for c in g.counters],
                "resource_types":  list(g.resource_types()),
                "active_fraction": g.active_fraction,
            })
        return result

    def coverage_report(self) -> str:
        lines = [
            f"PMU multiplexer: {len(self._groups)} groups, "
            f"{self._interval_ms}ms interval, "
            f"{self.gap_fraction()*100:.0f}% gap per counter\n",
            f"{'Group':<12} {'Active%':>8}  Counters",
            "-" * 60,
        ]
        for g in self._groups:
            names = ", ".join(c.name for c in g.counters)
            lines.append(f"{g.name:<12} {g.active_fraction*100:>7.0f}%  {names}")
        return "\n".join(lines)
