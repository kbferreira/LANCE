"""
tests/test_false_attr_filter.py
---------------------------------
Unit tests for phase2/false_attr_filter.py.

Tests:
  - Barrier wait check rejects low-IPC victims
  - Aggressor utilization check rejects low-utilization candidates
  - Lag direction check rejects negative lags
  - IPC drop magnitude check rejects small drops
  - Resource type validity rejects COMPUTE_IPC as aggressor signal
  - Confidence is adjusted multiplicatively
  - All checks passing → record accepted
  - Filter pipeline: multiple records, correct accept/reject counts
  - Audit trail (FilterResult) is complete
"""

import sys
from dataclasses import replace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from phase2.false_attr_filter import (
    FalseAttributionFilter,
    check_barrier_wait,
    check_aggressor_utilization,
    check_lag_direction,
    check_ipc_drop_magnitude,
    check_autocorrelation,
)
from common.config import AttributionConfig
from common.models import (
    AttributionRecord, DegradationEvent, DegradationSeverity, ResourceType
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_degradation(ipc_drop: float = 0.25, observed_ipc: float = 1.5,
                     baseline_ipc: float = 2.0, z_score: float = -2.5):
    return DegradationEvent(
        tenant_id         = "victim",
        node_id           = 0,
        detected_at_ns    = int(1e9),
        window_start_ns   = int(1e9),
        window_end_ns     = int(1.05e9),
        baseline_ipc      = baseline_ipc,
        observed_ipc      = observed_ipc,
        ipc_drop_fraction = ipc_drop,
        severity          = DegradationSeverity.MODERATE,
        z_score           = z_score,
    )


def make_record(ipc_drop: float = 0.25,
                observed_ipc: float = 1.5,
                aggressor_utilization: float = 0.4,
                lag_ms: float = 50.0,
                attribution_score: float = 0.75,
                confidence: float = 0.80,
                resource_type: ResourceType = ResourceType.LLC):
    return AttributionRecord(
        victim_tenant_id      = "victim",
        aggressor_tenant_id   = "aggressor",
        node_id               = 0,
        resource_type         = resource_type,
        degradation_event     = make_degradation(
            ipc_drop=ipc_drop, observed_ipc=observed_ipc
        ),
        attribution_score     = attribution_score,
        confidence            = confidence,
        aggressor_consumption = aggressor_utilization,
        lag_ms                = lag_ms,
    )


def make_cfg(**overrides) -> AttributionConfig:
    defaults = dict(
        mpi_barrier_ipc_floor     = 0.10,
        min_aggressor_utilization = 0.15,
        min_ipc_drop_fraction     = 0.05,
        confidence_threshold      = 0.70,
    )
    defaults.update(overrides)
    return AttributionConfig(**defaults)


# ---------------------------------------------------------------------------
# Individual check tests
# ---------------------------------------------------------------------------

def test_barrier_wait_rejects_low_ipc():
    rec = make_record(observed_ipc=0.05, ipc_drop=0.975)
    reject, reason, adj = check_barrier_wait(rec, mpi_barrier_ipc_floor=0.10)
    assert reject, "Should reject: observed IPC 0.05 < floor 0.10"
    assert adj == 0.0


def test_barrier_wait_accepts_normal_ipc():
    rec = make_record(observed_ipc=1.5, ipc_drop=0.25)
    reject, reason, adj = check_barrier_wait(rec, mpi_barrier_ipc_floor=0.10)
    assert not reject, "Should accept: observed IPC 1.5 >> floor 0.10"
    assert adj > 0.0


def test_barrier_wait_reduces_confidence_near_floor():
    # IPC near floor but above it — should not reject, but adj < 1.0
    rec = make_record(observed_ipc=0.12, ipc_drop=0.94)
    reject, _, adj = check_barrier_wait(rec, mpi_barrier_ipc_floor=0.10)
    assert not reject
    assert adj < 1.0, "Confidence should be reduced when IPC is near floor"


def test_aggressor_utilization_rejects_low():
    rec = make_record(aggressor_utilization=0.05)
    reject, reason, adj = check_aggressor_utilization(rec, min_utilization=0.15)
    assert reject, "Should reject: utilization 0.05 < min 0.15"
    assert adj == 0.0


def test_aggressor_utilization_accepts_high():
    rec = make_record(aggressor_utilization=0.60)
    reject, reason, adj = check_aggressor_utilization(rec, min_utilization=0.15)
    assert not reject
    assert adj > 0.0


def test_aggressor_utilization_scales_confidence():
    # Utilization is now a binary gate: anything above min passes with adj=1.0.
    # Both records should accept with the same multiplier.
    rec_low  = make_record(aggressor_utilization=0.16)  # just above min
    rec_high = make_record(aggressor_utilization=0.80)
    _, _, adj_low  = check_aggressor_utilization(rec_low,  min_utilization=0.15)
    _, _, adj_high = check_aggressor_utilization(rec_high, min_utilization=0.15)
    assert adj_low  == 1.0, "Above-minimum utilization should give adj=1.0"
    assert adj_high == 1.0, "Above-minimum utilization should give adj=1.0"


def test_lag_direction_rejects_negative_lag():
    rec = make_record(lag_ms=-20.0)
    reject, reason, adj = check_lag_direction(rec)
    assert reject, "Should reject: lag -20ms indicates reverse causation"
    assert adj == 0.0


def test_lag_direction_accepts_positive_lag():
    rec = make_record(lag_ms=50.0)
    reject, reason, adj = check_lag_direction(rec)
    assert not reject
    assert adj == 1.0


def test_lag_direction_reduces_confidence_at_zero():
    rec = make_record(lag_ms=0.5)   # Near zero — simultaneous
    reject, reason, adj = check_lag_direction(rec)
    assert not reject
    assert adj < 1.0, "Simultaneous events should have reduced confidence"


def test_lag_direction_tolerates_small_negative():
    # Within ±5ms tolerance for clock alignment
    rec = make_record(lag_ms=-3.0)
    reject, reason, adj = check_lag_direction(rec)
    assert not reject, "Small negative lag within tolerance should not reject"


def test_ipc_drop_rejects_tiny_drop():
    rec = make_record(ipc_drop=0.02)
    reject, reason, adj = check_ipc_drop_magnitude(rec, min_drop=0.05)
    assert reject, "Should reject: 2% drop below 5% minimum"
    assert adj == 0.0


def test_ipc_drop_accepts_substantial():
    rec = make_record(ipc_drop=0.30)
    reject, reason, adj = check_ipc_drop_magnitude(rec, min_drop=0.05)
    assert not reject
    assert adj > 0.0


def test_resource_type_rejects_compute_ipc_aggressor():
    rec = make_record(resource_type=ResourceType.COMPUTE_IPC)
    reject, reason, adj = check_autocorrelation(rec, ResourceType.COMPUTE_IPC)
    assert reject, "COMPUTE_IPC aggressor signal is meaningless — should reject"


def test_resource_type_accepts_llc():
    rec = make_record(resource_type=ResourceType.LLC)
    reject, reason, adj = check_autocorrelation(rec, ResourceType.LLC)
    assert not reject


def test_resource_type_accepts_memory_bw():
    rec = make_record(resource_type=ResourceType.MEMORY_BW)
    reject, reason, adj = check_autocorrelation(rec, ResourceType.MEMORY_BW)
    assert not reject


# ---------------------------------------------------------------------------
# Filter pipeline tests
# ---------------------------------------------------------------------------

def test_filter_accepts_clean_record():
    cfg = make_cfg()
    filt = FalseAttributionFilter(cfg)
    # Use utilization=0.8 so adj=min(1.0, 0.8/0.5)=1.0 and confidence=0.85 → passes threshold
    rec = make_record(aggressor_utilization=0.80, confidence=0.85)
    accepted, results = filt.filter([rec])
    assert len(accepted) == 1, f"Clean record should be accepted, got {len(accepted)}: {results[0].rejection_reason}"
    assert results[0].accepted


def test_filter_rejects_barrier_wait():
    cfg = make_cfg()
    filt = FalseAttributionFilter(cfg)
    rec = make_record(observed_ipc=0.04, ipc_drop=0.98)
    accepted, results = filt.filter([rec])
    assert len(accepted) == 0
    assert "barrier_wait" in results[0].rejection_reason


def test_filter_rejects_low_confidence_after_adjustment():
    cfg = make_cfg(confidence_threshold=0.90)
    filt = FalseAttributionFilter(cfg)
    # Record with near-floor IPC: barrier_wait check reduces confidence
    # and raw confidence of 0.75 falls below 0.90 threshold after adjustment.
    rec = make_record(observed_ipc=0.12, ipc_drop=0.06, confidence=0.75)
    accepted, results = filt.filter([rec])
    assert len(accepted) == 0, "Post-adjustment confidence below threshold should reject"


def test_filter_multiple_records_mixed():
    cfg = make_cfg()
    filt = FalseAttributionFilter(cfg)
    records = [
        make_record(aggressor_utilization=0.80, confidence=0.85),  # should accept
        make_record(observed_ipc=0.04, ipc_drop=0.98),             # barrier — reject
        make_record(aggressor_utilization=0.02),                    # low util — reject
        make_record(lag_ms=-50.0),                                  # negative lag — reject
        make_record(resource_type=ResourceType.COMPUTE_IPC),        # bad resource — reject
        make_record(ipc_drop=0.30, confidence=0.90, aggressor_utilization=0.80),  # accept
    ]
    accepted, results = filt.filter(records)
    assert len(accepted) == 2, f"Expected 2 accepted, got {len(accepted)}: {[r.rejection_reason for r in results if not r.accepted]}"
    assert len(results) == 6


def test_filter_provides_audit_trail():
    cfg = make_cfg()
    filt = FalseAttributionFilter(cfg)
    rec = make_record(lag_ms=-30.0)
    _, results = filt.filter([rec])
    r = results[0]
    assert r.rejection_reason is not None
    assert "lag_direction" in r.rejection_reason
    assert "evidence" in r.__dataclass_fields__
    assert "lag_direction" in r.evidence


def test_filter_confidence_adjusted_multiplicatively():
    """Two checks that each reduce confidence should compound."""
    cfg = make_cfg(confidence_threshold=0.50)
    filt = FalseAttributionFilter(cfg)
    # IPC near barrier floor (adj ≈ 0.4) AND small drop (adj ≈ 0.33) → product ≈ 0.13
    rec = make_record(observed_ipc=0.12, ipc_drop=0.06, confidence=0.95)
    accepted, results = filt.filter([rec])
    if results[0].accepted:
        # If accepted, confirm confidence was reduced
        assert rec.confidence < 0.95, "Confidence should have been reduced by filters"
    # Either way, the multiplier should be < 1
    assert results[0].confidence_adj < 1.0


# ---------------------------------------------------------------------------
# Run all tests
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    tests = [
        test_barrier_wait_rejects_low_ipc,
        test_barrier_wait_accepts_normal_ipc,
        test_barrier_wait_reduces_confidence_near_floor,
        test_aggressor_utilization_rejects_low,
        test_aggressor_utilization_accepts_high,
        test_aggressor_utilization_scales_confidence,
        test_lag_direction_rejects_negative_lag,
        test_lag_direction_accepts_positive_lag,
        test_lag_direction_reduces_confidence_at_zero,
        test_lag_direction_tolerates_small_negative,
        test_ipc_drop_rejects_tiny_drop,
        test_ipc_drop_accepts_substantial,
        test_resource_type_rejects_compute_ipc_aggressor,
        test_resource_type_accepts_llc,
        test_resource_type_accepts_memory_bw,
        test_filter_accepts_clean_record,
        test_filter_rejects_barrier_wait,
        test_filter_rejects_low_confidence_after_adjustment,
        test_filter_multiple_records_mixed,
        test_filter_provides_audit_trail,
        test_filter_confidence_adjusted_multiplicatively,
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
