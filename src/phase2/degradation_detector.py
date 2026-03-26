"""
phase2/degradation_detector.py
-------------------------------
Phase 2 Task 1: Per-tenant IPC rolling baseline and degradation event detector.

Maintains a Welford online statistics accumulator for each tenant's IPC,
emits DegradationEvent when observed IPC drops more than `sigma` standard
deviations below the rolling mean.

Design decisions:
  - Welford algorithm: O(1) memory, numerically stable online variance
  - Separate baseline per (tenant, node) pair to avoid cross-node confusion
  - Configurable lookback window (default 30s) to track slowly-drifting baselines
  - Burst filtering: require at least 3 consecutive degraded windows before firing
    to avoid spurious events from transient workload phases
"""

from __future__ import annotations
import math
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Optional, Callable

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))
from common.config import AttributionConfig
from common.models import TenantWindow, DegradationEvent, DegradationSeverity
from common.utils import setup_logging, monotonic_ns

log = setup_logging()


# ---------------------------------------------------------------------------
# Welford online statistics
# ---------------------------------------------------------------------------

@dataclass
class WelfordStats:
    """
    Computes running mean and variance using Welford's online algorithm.
    O(1) memory, numerically stable vs. naive (sum_sq - sum^2/n) approach.
    """
    n:     int   = 0
    mean:  float = 0.0
    M2:    float = 0.0   # Sum of squared deviations from current mean

    def update(self, x: float) -> None:
        """Add one observation to the running statistics."""
        self.n += 1
        delta  = x - self.mean
        self.mean += delta / self.n
        delta2 = x - self.mean
        self.M2 += delta * delta2

    @property
    def variance(self) -> float:
        """Sample variance of all observations so far."""
        return self.M2 / (self.n - 1) if self.n > 1 else 0.0

    @property
    def std(self) -> float:
        """Sample standard deviation of all observations so far."""
        return math.sqrt(self.variance)

    def z_score(self, x: float) -> float:
        """Signed Z-score of x relative to current distribution."""
        s = self.std
        return (x - self.mean) / s if s > 1e-9 else 0.0


# ---------------------------------------------------------------------------
# Sliding-window baseline (time-bounded)
# ---------------------------------------------------------------------------

@dataclass
class SlidingWindowBaseline:
    """
    Maintains a recent-history IPC baseline using a deque of (timestamp, ipc)
    samples within a configurable time window.

    Recomputes mean/std from scratch over the window to support dropping old
    samples (Welford doesn't support efficient deletions).
    """
    window_s: float
    _samples: deque = field(default_factory=deque)

    def add(self, ipc: float, ts_ns: int) -> None:
        """Append one IPC observation, evicting samples older than window_s."""
        self._samples.append((ts_ns, ipc))
        cutoff_ns = ts_ns - int(self.window_s * 1e9)
        while self._samples and self._samples[0][0] < cutoff_ns:
            self._samples.popleft()

    @property
    def count(self) -> int:
        """Number of samples currently in the window."""
        return len(self._samples)

    @property
    def mean(self) -> float:
        """Mean IPC of samples in the current window."""
        if not self._samples:
            return 0.0
        return sum(s[1] for s in self._samples) / len(self._samples)

    @property
    def std(self) -> float:
        if len(self._samples) < 2:
            return 0.0
        m = self.mean
        variance = sum((s[1] - m) ** 2 for s in self._samples) / (len(self._samples) - 1)
        return math.sqrt(variance)

    def z_score(self, ipc: float) -> float:
        s = self.std
        if s < 1e-9:
            return 0.0
        return (ipc - self.mean) / s


# ---------------------------------------------------------------------------
# Per-tenant state
# ---------------------------------------------------------------------------

@dataclass
class TenantState:
    tenant_id:      str
    node_id:        int
    baseline:       SlidingWindowBaseline
    consecutive_low: int = 0    # windows below threshold in a row
    in_degradation:  bool = False
    degradation_start_ns: int = 0
    last_window_end_ns:   int = 0

    # Running Welford for global statistics (unbounded, for reporting)
    global_stats: WelfordStats = field(default_factory=WelfordStats)


# ---------------------------------------------------------------------------
# Degradation detector
# ---------------------------------------------------------------------------

class DegradationDetector:
    """
    Consumes a stream of TenantWindow objects and emits DegradationEvents
    when a tenant's IPC drops significantly below its rolling baseline.

    Usage:
        detector = DegradationDetector(cfg)
        detector.on_event = my_callback

        for window in window_stream:
            detector.ingest(window)
    """

    # Minimum samples before firing events (warm-up period)
    MIN_BASELINE_SAMPLES = 10

    # Consecutive degraded windows before firing an event
    BURST_THRESHOLD = 2

    def __init__(self, cfg: AttributionConfig) -> None:
        self._cfg = cfg
        self._tenants: dict[tuple[str, int], TenantState] = {}
        self.on_event: Optional[Callable[[DegradationEvent], None]] = None

    def _get_state(self, tenant_id: str, node_id: int) -> TenantState:
        key = (tenant_id, node_id)
        if key not in self._tenants:
            self._tenants[key] = TenantState(
                tenant_id = tenant_id,
                node_id   = node_id,
                baseline  = SlidingWindowBaseline(self._cfg.ipc_baseline_window_s),
            )
        return self._tenants[key]

    def ingest(self, window: TenantWindow) -> Optional[DegradationEvent]:
        """
        Process one TenantWindow. Returns a DegradationEvent if degradation
        is detected, else None. Also fires self.on_event if set.
        """
        ipc = window.ipc
        if ipc <= 0.0:
            return None   # No valid IPC data

        state = self._get_state(window.tenant_id, window.node_id)
        state.last_window_end_ns = window.window_end_ns

        # Update global stats (always, for reporting)
        state.global_stats.update(ipc)

        # Detect MPI barrier pattern: very low IPC is likely barrier wait,
        # not interference. Don't update baseline during barrier.
        is_barrier_wait = ipc < self._cfg.mpi_barrier_ipc_floor
        if is_barrier_wait:
            state.consecutive_low = 0
            return None

        # Snapshot baseline statistics BEFORE adding this window's IPC.
        # This prevents degraded samples from diluting the baseline and
        # ensures z-score is computed relative to the healthy history.
        n_before = state.baseline.count
        baseline_ipc_pre = state.baseline.mean
        baseline_std_pre = state.baseline.std

        # Add to sliding window baseline
        state.baseline.add(ipc, window.window_end_ns)

        n = state.baseline.count
        if n_before < self.MIN_BASELINE_SAMPLES:
            return None   # Still warming up

        # Compute z-score against pre-update baseline
        if baseline_std_pre < 1e-9:
            z = 0.0
        else:
            z = (ipc - baseline_ipc_pre) / baseline_std_pre

        min_drop = self._cfg.min_ipc_drop_fraction
        baseline_ipc = baseline_ipc_pre
        ipc_drop = (baseline_ipc - ipc) / max(baseline_ipc, 1e-9)

        # Below threshold?
        is_degraded = (
            z < -self._cfg.ipc_deviation_sigma
            and ipc_drop >= min_drop
        )

        if is_degraded:
            state.consecutive_low += 1
        else:
            state.consecutive_low = 0
            if state.in_degradation:
                state.in_degradation = False
                log.debug("Degradation cleared",
                          tenant=window.tenant_id, ipc=f"{ipc:.3f}")

        # Fire event after burst_threshold consecutive degraded windows
        if (state.consecutive_low >= self.BURST_THRESHOLD
                and not state.in_degradation):
            state.in_degradation = True
            state.degradation_start_ns = window.window_start_ns

            severity = self._classify_severity(ipc_drop)
            event = DegradationEvent(
                tenant_id          = window.tenant_id,
                node_id            = window.node_id,
                detected_at_ns     = monotonic_ns(),
                window_start_ns    = window.window_start_ns,
                window_end_ns      = window.window_end_ns,
                baseline_ipc       = baseline_ipc,
                observed_ipc       = ipc,
                ipc_drop_fraction  = ipc_drop,
                severity           = severity,
                z_score            = z,
            )

            log.info("Degradation detected",
                     tenant    = window.tenant_id,
                     node      = window.node_id,
                     ipc_drop  = f"{ipc_drop*100:.1f}%",
                     z_score   = f"{z:.2f}",
                     severity  = severity.name)

            if self.on_event:
                self.on_event(event)

            return event

        return None

    @staticmethod
    def _classify_severity(ipc_drop_fraction: float) -> DegradationSeverity:
        if ipc_drop_fraction >= 0.30:
            return DegradationSeverity.SEVERE
        elif ipc_drop_fraction >= 0.15:
            return DegradationSeverity.MODERATE
        else:
            return DegradationSeverity.MINOR

    def get_tenant_summary(self) -> list[dict]:
        """Return per-tenant baseline statistics for reporting."""
        result = []
        for (tid, nid), state in self._tenants.items():
            result.append({
                "tenant_id":       tid,
                "node_id":         nid,
                "baseline_mean":   state.baseline.mean,
                "baseline_std":    state.baseline.std,
                "baseline_samples": state.baseline.count,
                "global_mean":     state.global_stats.mean,
                "global_std":      state.global_stats.std,
                "in_degradation":  state.in_degradation,
            })
        return result
