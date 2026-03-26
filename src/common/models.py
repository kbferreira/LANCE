"""
common/models.py
----------------
Shared data structures used across all phases of the attribution system.
All dataclasses are dataclass(slots=True) for memory efficiency — these
objects are created at millions-per-second rates in the hot path.
"""

from __future__ import annotations
from dataclasses import dataclass, field
from enum import IntEnum, auto
from typing import Optional
import time


# ---------------------------------------------------------------------------
# Resource taxonomy
# ---------------------------------------------------------------------------

class ResourceType(IntEnum):
    LLC           = 0   # Last-level cache
    MEMORY_BW     = 1   # Memory bandwidth (read + write)
    NUMA_REMOTE   = 2   # NUMA remote accesses
    PCIE          = 3   # PCIe DMA transactions
    COMPUTE_IPC   = 4   # Instructions per cycle (victim signal)
    INTERCONNECT  = 5   # HCA credit stalls / send queue depth
    GPU_SM        = 6   # GPU SM occupancy (future)


class WorkloadClass(IntEnum):
    MPI_COMPUTE   = auto()
    MPI_ALLREDUCE = auto()
    ML_TRAINING   = auto()
    IO_SEQUENTIAL = auto()
    IO_RANDOM     = auto()
    UNKNOWN       = auto()


# ---------------------------------------------------------------------------
# Raw telemetry from eBPF collector
# ---------------------------------------------------------------------------

@dataclass(slots=True)
class CounterSample:
    """
    A single hardware performance counter observation for one tenant.
    Produced by the eBPF ring buffer consumer at ~1 kHz per CPU per tenant.
    """
    timestamp_ns:   int           # CLOCK_MONOTONIC_RAW nanoseconds
    node_id:        int           # Cluster node index
    cpu_id:         int           # Logical CPU
    cgroup_id:      int           # bpf_get_current_cgroup_id() — tenant identity
    tenant_id:      str           # Resolved from cgroup_id via cgroup map
    resource:       ResourceType
    value:          int           # Raw counter delta since last sample
    sample_period:  int           # Sampling period in events (for PEBS)
    pmu_slot:       int           # Which PMU counter slot was used


@dataclass(slots=True)
class IPCSample:
    """Paired instruction + cycle counts for IPC computation."""
    timestamp_ns:   int
    node_id:        int
    cpu_id:         int
    tenant_id:      str
    instructions:   int           # INST_RETIRED delta
    cycles:         int           # CPU_CLK_UNHALTED delta

    @property
    def ipc(self) -> float:
        """Instructions Per Cycle computed from this paired sample."""
        return self.instructions / max(self.cycles, 1)


# ---------------------------------------------------------------------------
# Processed / windowed telemetry
# ---------------------------------------------------------------------------

@dataclass
class TenantWindow:
    """
    Aggregated telemetry for one tenant over one time window.
    Windows are non-overlapping, 10–100 ms configurable.
    """
    tenant_id:          str
    node_id:            int
    window_start_ns:    int
    window_end_ns:      int

    # Per-resource totals over the window
    llc_misses:         int   = 0
    llc_hits:           int   = 0
    mem_bw_bytes:       int   = 0    # Estimated from OFFCORE_REQUESTS * cache_line_size
    numa_remote_accesses: int = 0
    pcie_txn_count:     int   = 0
    instructions:       int   = 0
    cycles:             int   = 0

    # Derived
    @property
    def ipc(self) -> float:
        """Instructions Per Cycle (IPC) for this window. Primary victim health signal."""
        return self.instructions / max(self.cycles, 1)

    @property
    def llc_miss_rate(self) -> float:
        """Fraction of LLC accesses that were cache misses. Key aggressor signal."""
        total = self.llc_misses + self.llc_hits
        return self.llc_misses / max(total, 1)

    @property
    def duration_ms(self) -> float:
        """Window duration in milliseconds."""
        return (self.window_end_ns - self.window_start_ns) / 1e6


# ---------------------------------------------------------------------------
# Degradation events (output of Phase 2 degradation detector)
# ---------------------------------------------------------------------------

class DegradationSeverity(IntEnum):
    MINOR    = 1   # 5–15% IPC drop
    MODERATE = 2   # 15–30% IPC drop
    SEVERE   = 3   # > 30% IPC drop


@dataclass
class DegradationEvent:
    """
    Emitted when a tenant's IPC drops significantly below its rolling baseline.
    This is the *victim* signal that triggers an attribution query.
    """
    tenant_id:          str
    node_id:            int
    detected_at_ns:     int
    window_start_ns:    int
    window_end_ns:      int
    baseline_ipc:       float       # Rolling mean IPC over lookback period
    observed_ipc:       float       # IPC in the degraded window
    ipc_drop_fraction:  float       # (baseline - observed) / baseline
    severity:           DegradationSeverity
    z_score:            float       # Standard deviations below baseline


# ---------------------------------------------------------------------------
# Attribution records (output of Phase 2 causal scorer)
# ---------------------------------------------------------------------------

@dataclass
class AttributionRecord:
    """
    The primary output of the attribution engine.
    Asserts that aggressor_tenant caused fraction `confidence` of the
    observed degradation in victim_tenant via resource `resource_type`.
    """
    victim_tenant_id:       str
    aggressor_tenant_id:    str
    node_id:                int
    resource_type:          ResourceType
    degradation_event:      DegradationEvent
    attribution_score:      float       # Lagged cross-correlation coefficient [0,1]
    confidence:             float       # P(true attribution) after false-attr filter
    aggressor_consumption:  float       # Resource utilization fraction of aggressor
    lag_ms:                 float       # Lag at which correlation peaks (causal ordering)
    attributed_at_ns:       int = field(default_factory=lambda: time.monotonic_ns())

    @property
    def is_actionable(self) -> bool:
        """Attribution is strong enough to warrant enforcement action.
        Uses 0.70 as the default actionability floor; the enforcement loop
        applies the configured dead_band_confidence on top of this."""
        return self.confidence >= 0.70 and self.degradation_event.ipc_drop_fraction >= 0.05


# ---------------------------------------------------------------------------
# Enforcement actions (output of Phase 4)
# ---------------------------------------------------------------------------

class EnforcementAction(IntEnum):
    NONE            = 0
    MBA_THROTTLE    = 1   # Reduce aggressor memory bandwidth via Intel MBA
    CAT_PARTITION   = 2   # Resize LLC ways via Intel CAT
    NUMA_REBIND     = 3   # Migrate aggressor to less-contested NUMA node
    JOB_MIGRATE     = 4   # Full job migration (last resort)


@dataclass
class EnforcementDecision:
    attribution:        AttributionRecord
    action:             EnforcementAction
    target_tenant_id:   str
    parameter:          float           # MBA %throttle, CAT way count, NUMA node id
    decided_at_ns:      int = field(default_factory=lambda: time.monotonic_ns())
    applied_at_ns:      Optional[int] = None
    reverted_at_ns:     Optional[int] = None
    outcome_ipc_delta:  Optional[float] = None   # Post-enforcement IPC change in victim


# ---------------------------------------------------------------------------
# Multi-node fabric telemetry
# ---------------------------------------------------------------------------

@dataclass(slots=True)
class FabricSample:
    """HCA / InfiniBand counter sample from Phase 3 fabric collector."""
    timestamp_ns:   int
    node_id:        int
    port_id:        int
    tenant_id:      str             # Best-effort from job placement map
    tx_bytes:       int
    rx_bytes:       int
    credit_stalls:  int             # Send credit wait cycles
    send_queue_depth: int
    retransmits:    int
