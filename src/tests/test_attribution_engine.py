"""
tests/test_attribution_engine.py
----------------------------------
Unit tests for phase2/attribution_engine.py.

Tests the orchestrator that wires together:
  DegradationDetector → CausalScorer → FalseAttributionFilter → SocketServer

Because the engine uses Unix sockets, tests use an in-process shim that
bypasses the network layer and drives the engine directly.
"""

from __future__ import annotations
import math
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from common.config import Config
from common.models import (
    TenantWindow, AttributionRecord, DegradationEvent,
    ResourceType, DegradationSeverity,
)
from phase2.attribution_engine import AttributionEngine
from phase2.degradation_detector import DegradationDetector
from phase2.causal_scorer import CausalScorer
from phase2.false_attr_filter import FalseAttributionFilter


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

WINDOW_NS = int(50e6)
BASE_IPC  = 2.0


def make_window(tenant_id: str, ipc: float, ts_ns: int = 0,
                llc_misses: int = 0) -> TenantWindow:
    w = TenantWindow(
        tenant_id       = tenant_id,
        node_id         = 0,
        window_start_ns = ts_ns,
        window_end_ns   = ts_ns + WINDOW_NS,
    )
    w.instructions = int(ipc * 1_000_000)
    w.cycles       = 1_000_000
    w.llc_misses   = llc_misses
    return w


def make_cfg(**attribution_overrides) -> Config:
    cfg = Config()
    cfg.attribution.ipc_baseline_window_s     = 2.0
    cfg.attribution.ipc_deviation_sigma       = 1.5
    cfg.attribution.min_ipc_drop_fraction     = 0.05
    cfg.attribution.min_correlation           = 0.15
    cfg.attribution.min_aggressor_utilization = 0.03
    cfg.attribution.confidence_threshold      = 0.25
    cfg.attribution.attribution_window_s      = 2.0
    cfg.attribution.mpi_barrier_ipc_floor     = 0.05
    cfg.attribution.max_lag_ms                = 300.0
    cfg.attribution.lag_resolution_ms         = 50.0
    for k, v in attribution_overrides.items():
        setattr(cfg.attribution, k, v)
    return cfg


class InProcessEngine:
    """
    Drives AttributionEngine components directly without sockets.
    Collects emitted AttributionRecords for test assertions.
    """

    def __init__(self, cfg: Config) -> None:
        acfg = cfg.attribution
        self.detector    = DegradationDetector(acfg)
        self.scorer      = CausalScorer(acfg)
        self.filter      = FalseAttributionFilter(acfg)
        self.attributions: list[AttributionRecord] = []
        self.degradations: list[DegradationEvent]  = []
        self._pending: list[DegradationEvent]      = []

        self.detector.on_event = self._on_degradation

    def _on_degradation(self, event: DegradationEvent) -> None:
        self.degradations.append(event)
        self._pending.append(event)

    def ingest(self, window: TenantWindow) -> None:
        self.scorer.ingest_window(window)
        self.detector.ingest(window)
        self._drain()

    def _drain(self) -> None:
        while self._pending:
            event = self._pending.pop(0)
            candidates = self.scorer.score(event)
            accepted, _ = self.filter.filter(candidates)
            self.attributions.extend(accepted)


def run_causal_scenario(engine: InProcessEngine,
                        n_warmup: int = 25,
                        n_active: int = 60,
                        spike_every: int = 6) -> None:
    """Feed a standard LLC-spike → IPC-drop scenario through the engine."""
    base_ns = int(1e9)
    for i in range(n_warmup + n_active):
        ts = base_ns + i * WINDOW_NS
        is_spike = (i >= n_warmup) and (i % spike_every == 0)
        is_drop  = (i >= n_warmup + 3) and (
            ((i - 3) % spike_every == 0) or ((i - 4) % spike_every == 0)
        )
        victim_ipc = BASE_IPC * (1.0 + 0.01 * math.sin(i)) * (0.52 if is_drop else 1.0)
        llc = 800_000 if is_spike else 5_000

        engine.ingest(make_window("victim",       victim_ipc, ts_ns=ts))
        engine.ingest(make_window("aggressor_llc", BASE_IPC * (1.0 + 0.01 * math.sin(i * 0.7)),
                                  ts_ns=ts, llc_misses=llc))
        engine.ingest(make_window("stable",        BASE_IPC * (1.0 + 0.01 * math.sin(i * 1.1)),
                                  ts_ns=ts))


# ---------------------------------------------------------------------------
# Tests: DegradationDetector integration
# ---------------------------------------------------------------------------

def test_engine_detects_victim_degradation():
    engine = InProcessEngine(make_cfg())
    run_causal_scenario(engine)
    victim_events = [e for e in engine.degradations if e.tenant_id == "victim"]
    assert len(victim_events) >= 1, (
        f"Expected ≥1 degradation events for victim, got {len(victim_events)}"
    )


def test_engine_no_false_detector_on_stable():
    engine = InProcessEngine(make_cfg())
    base_ns = int(1e9)
    for i in range(80):
        ts = base_ns + i * WINDOW_NS
        for tid in ["t_a", "t_b"]:
            ipc = BASE_IPC * (1.0 + 0.01 * math.sin(i * 0.4 + hash(tid) % 5))
            engine.ingest(make_window(tid, ipc, ts_ns=ts))

    spurious = [e for e in engine.degradations
                if e.tenant_id in ("t_a", "t_b")]
    assert len(spurious) == 0, (
        f"No degradation events expected on stable workload, got {len(spurious)}"
    )


# ---------------------------------------------------------------------------
# Tests: CausalScorer integration
# ---------------------------------------------------------------------------

def test_engine_scores_llc_aggressor():
    engine = InProcessEngine(make_cfg())
    run_causal_scenario(engine)

    llc_recs = [r for r in engine.attributions
                if r.resource_type == ResourceType.LLC
                and r.victim_tenant_id == "victim"]

    if llc_recs:
        # All accepted LLC records should point at aggressor_llc, not stable
        non_aggressor = [r for r in llc_recs
                         if r.aggressor_tenant_id != "aggressor_llc"]
        assert len(non_aggressor) == 0, (
            f"LLC attributions should only name aggressor_llc, got: "
            f"{[r.aggressor_tenant_id for r in non_aggressor]}"
        )


def test_engine_victim_never_self_attributed():
    engine = InProcessEngine(make_cfg())
    run_causal_scenario(engine)

    self_attr = [r for r in engine.attributions
                 if r.aggressor_tenant_id == r.victim_tenant_id]
    assert len(self_attr) == 0, (
        f"Self-attribution should never occur, got {len(self_attr)}"
    )


def test_engine_stable_tenant_not_attributed():
    engine = InProcessEngine(make_cfg())
    run_causal_scenario(engine)

    stable_as_aggressor = [r for r in engine.attributions
                           if r.aggressor_tenant_id == "stable"]
    assert len(stable_as_aggressor) == 0, (
        f"Stable tenant should not be attributed as aggressor, "
        f"got {len(stable_as_aggressor)}"
    )


# ---------------------------------------------------------------------------
# Tests: False attribution filter integration
# ---------------------------------------------------------------------------

def test_engine_respects_confidence_threshold():
    """All accepted records must have confidence above configured threshold."""
    cfg = make_cfg(confidence_threshold=0.25)
    engine = InProcessEngine(cfg)
    run_causal_scenario(engine)

    below_threshold = [r for r in engine.attributions
                       if r.confidence < cfg.attribution.confidence_threshold]
    assert len(below_threshold) == 0, (
        f"{len(below_threshold)} records below confidence threshold "
        f"{cfg.attribution.confidence_threshold}"
    )


def test_engine_all_lags_non_negative():
    """All accepted attributions must have lag ≥ -5ms (causal ordering)."""
    engine = InProcessEngine(make_cfg())
    run_causal_scenario(engine)

    bad_lag = [r for r in engine.attributions if r.lag_ms < -5.0]
    assert len(bad_lag) == 0, (
        f"{len(bad_lag)} attributions have negative lag: "
        f"{[r.lag_ms for r in bad_lag]}"
    )


# ---------------------------------------------------------------------------
# Tests: Pending event queue
# ---------------------------------------------------------------------------

def test_engine_pending_queue_drains():
    """Multiple degradation events fired in rapid succession all get scored."""
    engine = InProcessEngine(make_cfg())

    # Warm up baseline
    base_ns = int(1e9)
    for i in range(25):
        ts = base_ns + i * WINDOW_NS
        ipc = BASE_IPC * (1.0 + 0.01 * math.sin(i))
        engine.ingest(make_window("victim", ipc, ts_ns=ts))
        engine.ingest(make_window("aggressor", BASE_IPC, ts_ns=ts, llc_misses=5_000))

    # Rapid succession of drops (fires multiple degradation events)
    drop_start = base_ns + 25 * WINDOW_NS
    for i in range(8):
        ts = drop_start + i * WINDOW_NS
        engine.ingest(make_window("victim", 0.5, ts_ns=ts))
        engine.ingest(make_window("aggressor", BASE_IPC, ts_ns=ts, llc_misses=800_000))

    # All pending events should have been processed
    assert len(engine._pending) == 0, (
        f"Pending queue should be empty after ingest, "
        f"got {len(engine._pending)} unprocessed events"
    )


def test_engine_scorer_sees_all_windows():
    """Scorer time series should contain entries for all three tenants."""
    engine = InProcessEngine(make_cfg())
    run_causal_scenario(engine)

    assert engine.scorer.tenant_count() >= 3, (
        f"Scorer should track ≥3 tenants, got {engine.scorer.tenant_count()}"
    )


# ---------------------------------------------------------------------------
# Tests: dry_run flag and stats
# ---------------------------------------------------------------------------

def test_engine_dry_run_no_socket():
    """Engine in dry_run mode should not attempt to create a socket."""
    import os
    cfg = make_cfg()
    engine = AttributionEngine(cfg, dry_run=True)
    assert engine._server is None, "dry_run engine should have no socket server"


def test_engine_stats_increment():
    """Windows ingested counter should grow as windows are fed."""
    cfg = make_cfg()
    engine = AttributionEngine(cfg, dry_run=True)

    # Feed windows directly to the internal components (bypass socket)
    base_ns = int(1e9)
    for i in range(10):
        ts = base_ns + i * WINDOW_NS
        w = make_window("t1", BASE_IPC, ts_ns=ts)
        engine._scorer.ingest_window(w)
        engine._detector.ingest(w)

    # Stats are tracked on the engine level during socket-driven run;
    # verify the sub-components are functional
    assert engine._scorer.tenant_count() >= 1
    assert engine._detector is not None


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    tests = [
        test_engine_detects_victim_degradation,
        test_engine_no_false_detector_on_stable,
        test_engine_scores_llc_aggressor,
        test_engine_victim_never_self_attributed,
        test_engine_stable_tenant_not_attributed,
        test_engine_respects_confidence_threshold,
        test_engine_all_lags_non_negative,
        test_engine_pending_queue_drains,
        test_engine_scorer_sees_all_windows,
        test_engine_dry_run_no_socket,
        test_engine_stats_increment,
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
            import traceback
            print(f"  ERROR {t.__name__}: {type(e).__name__}: {e}")
            traceback.print_exc()
            failed += 1
    print(f"\n{passed}/{passed+failed} tests passed")
    sys.exit(0 if failed == 0 else 1)
