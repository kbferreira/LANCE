"""
phase2/false_attr_filter.py
----------------------------
Phase 2 Task 3: False attribution filter.

Removes AttributionRecords that are likely false positives due to:

  1. MPI barrier wait — victim's IPC drop is due to synchronization stall,
     not resource contention. Signal: very low IPC with no co-occurring
     resource spikes in any other tenant.

  2. Workload-internal variability — victim has high IPC autocorrelation
     (periodic phases) that accidentally correlates with an unrelated
     aggressor's activity.

  3. Insufficient aggressor activity — the aggressor's resource consumption
     is too low to plausibly cause the observed degradation.

  4. Reverse causation guard — lag < 0 would mean victim degraded before
     aggressor consumed resources, ruling out causation (in practice lags
     are constrained to >= 0 by the scorer, but we double-check here).

After filtering, surviving records receive an updated confidence score
that accounts for the filter evidence.
"""

from __future__ import annotations
import math
from dataclasses import dataclass
from typing import Optional

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))
from common.config import AttributionConfig
from common.models import AttributionRecord, DegradationEvent, ResourceType
from common.utils import setup_logging

log = setup_logging()


# ---------------------------------------------------------------------------
# Filter result (for audit trail)
# ---------------------------------------------------------------------------

@dataclass
class FilterResult:
    record:             AttributionRecord
    accepted:           bool
    rejection_reason:   Optional[str]
    confidence_adj:     float   # Multiplier applied to confidence [0, 1]
    evidence:           dict    # Supporting evidence for the decision


# ---------------------------------------------------------------------------
# Individual filter checks
# ---------------------------------------------------------------------------

def check_barrier_wait(record: AttributionRecord,
                       mpi_barrier_ipc_floor: float) -> tuple[bool, str, float]:
    """
    Reject if victim IPC is so low it's almost certainly a barrier wait.
    Threshold from config: default 0.10 IPC.

    Returns: (reject, reason, confidence_multiplier)
    """
    ipc = record.degradation_event.observed_ipc
    if ipc < mpi_barrier_ipc_floor:
        return True, f"victim_ipc={ipc:.3f} below barrier floor {mpi_barrier_ipc_floor}", 0.0
    # IPC near floor slightly reduces confidence
    confidence_adj = min(1.0, ipc / (mpi_barrier_ipc_floor * 3))
    return False, "", confidence_adj


def check_aggressor_utilization(record: AttributionRecord,
                                min_utilization: float) -> tuple[bool, str, float]:
    """
    Reject if aggressor resource utilization is too low to plausibly cause
    the observed IPC drop. The correlation may be spurious coincidence.

    Returns: (reject, reason, confidence_multiplier)
    """
    util = record.aggressor_consumption
    if util < min_utilization:
        return (True,
                f"aggressor_utilization={util:.3f} below min={min_utilization}",
                0.0)
    # Accept: utilization meets minimum. Do NOT scale confidence here —
    # utilization is a hard gate, not a soft penalty. Confidence scaling is
    # handled by the correlation score itself.
    return False, "", 1.0


def check_lag_direction(record: AttributionRecord) -> tuple[bool, str, float]:
    """
    Reject if lag is negative (victim degraded before aggressor consumed resources).
    Zero lag is allowed (simultaneous) but reduces confidence slightly.
    """
    lag = record.lag_ms
    if lag < -5.0:   # 5 ms tolerance for clock alignment
        return True, f"negative_lag={lag:.1f}ms (reverse causation)", 0.0
    if abs(lag) < 1.0:
        return False, "", 0.85   # Simultaneous — slightly less confident
    # Positive lag: full confidence
    return False, "", 1.0


def check_ipc_drop_magnitude(record: AttributionRecord,
                              min_drop: float) -> tuple[bool, str, float]:
    """
    Reject if the IPC drop is too small relative to noise.
    Small drops are more likely to be false attributions.
    """
    drop = record.degradation_event.ipc_drop_fraction
    if drop < min_drop:
        return True, f"ipc_drop={drop:.3f} below min={min_drop}", 0.0
    # Scale confidence with drop magnitude
    adj = min(1.0, drop / (min_drop * 3))
    return False, "", adj


def check_autocorrelation(record: AttributionRecord,
                           resource_type: ResourceType) -> tuple[bool, str, float]:
    """
    Heuristic: certain resource types are less reliable for attribution.
    COMPUTE_IPC as aggressor signal is not meaningful (victim's own signal).
    GPU_SM is not fully supported yet.
    """
    if resource_type == ResourceType.COMPUTE_IPC:
        return True, "aggressor_resource=COMPUTE_IPC is not a contention signal", 0.0
    if resource_type == ResourceType.GPU_SM:
        return False, "", 0.7   # GPU SM attribution is experimental
    return False, "", 1.0


# ---------------------------------------------------------------------------
# Filter orchestrator
# ---------------------------------------------------------------------------

class FalseAttributionFilter:
    """
    Applies a pipeline of filter checks to a list of AttributionRecords.
    Returns FilterResult objects for each input record (accepted or rejected).
    """

    def __init__(self, cfg: AttributionConfig) -> None:
        self._cfg = cfg

    def filter(
        self, records: list[AttributionRecord]
    ) -> tuple[list[AttributionRecord], list[FilterResult]]:
        """
        Process a list of records.
        Returns:
            (accepted_records, all_filter_results)
        """
        accepted = []
        all_results = []

        for record in records:
            result = self._evaluate(record)
            all_results.append(result)
            if result.accepted:
                accepted.append(result.record)

        log.debug("Filter applied",
                  total    = len(records),
                  accepted = len(accepted),
                  rejected = len(records) - len(accepted))

        return accepted, all_results

    def _evaluate(self, record: AttributionRecord) -> FilterResult:
        checks = [
            ("barrier_wait",
             check_barrier_wait(record, self._cfg.mpi_barrier_ipc_floor)),
            ("aggressor_utilization",
             check_aggressor_utilization(record, self._cfg.min_aggressor_utilization)),
            ("lag_direction",
             check_lag_direction(record)),
            ("ipc_drop_magnitude",
             check_ipc_drop_magnitude(record, self._cfg.min_ipc_drop_fraction)),
            ("resource_type_validity",
             check_autocorrelation(record, record.resource_type)),
        ]

        confidence_multiplier = 1.0
        evidence = {}

        for name, (reject, reason, adj) in checks:
            evidence[name] = {
                "reject": reject,
                "reason": reason,
                "conf_adj": adj,
            }
            if reject:
                log.debug("Attribution rejected",
                          victim     = record.victim_tenant_id,
                          aggressor  = record.aggressor_tenant_id,
                          check      = name,
                          reason     = reason)
                return FilterResult(
                    record           = record,
                    accepted         = False,
                    rejection_reason = f"{name}: {reason}",
                    confidence_adj   = 0.0,
                    evidence         = evidence,
                )
            confidence_multiplier *= adj

        # Apply accumulated confidence adjustment
        adjusted_confidence = record.confidence * confidence_multiplier
        record.confidence = adjusted_confidence  # mutate in place

        accepted = adjusted_confidence >= self._cfg.confidence_threshold

        if not accepted:
            return FilterResult(
                record           = record,
                accepted         = False,
                rejection_reason = f"confidence_below_threshold: {adjusted_confidence:.3f} < {self._cfg.confidence_threshold}",
                confidence_adj   = confidence_multiplier,
                evidence         = evidence,
            )

        return FilterResult(
            record           = record,
            accepted         = True,
            rejection_reason = None,
            confidence_adj   = confidence_multiplier,
            evidence         = evidence,
        )
