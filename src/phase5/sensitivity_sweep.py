#!/usr/bin/env python3
"""
phase5/sensitivity_sweep.py
-----------------------------
Phase 0 / Phase 5 Task: Sensitivity analysis.

Sweeps attribution system parameters against synthetic ground truth
to produce the sensitivity table from Section 5 of the research plan.

For each parameter combination, runs N simulation trials and measures:
  - Precision (1 - false attribution rate)
  - Recall    (detection rate)
  - F1
  - Mean attribution latency (ms)
  - Mean false-negative rate

Parameters swept:
  - ipc_deviation_sigma     [1.0, 1.5, 2.0, 2.5, 3.0]
  - max_lag_ms              [100, 200, 300, 500]
  - min_correlation         [0.15, 0.25, 0.35, 0.50]
  - window_ms               [20, 50, 100, 200]   (telemetry resolution)

Usage:
    python3 phase5/sensitivity_sweep.py
    python3 phase5/sensitivity_sweep.py --param sigma --output sweep_sigma.json
    python3 phase5/sensitivity_sweep.py --full          # all params (slow)
    python3 phase5/sensitivity_sweep.py --n-trials 20   # more trials
"""

from __future__ import annotations
import argparse
import json
import math
import random
import sys
import time
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).parent.parent))

from common.config import AttributionConfig
from common.models import (
    TenantWindow, DegradationEvent, DegradationSeverity,
    AttributionRecord, ResourceType,
)
from phase2.degradation_detector import DegradationDetector
from phase2.causal_scorer import CausalScorer
from phase2.false_attr_filter import FalseAttributionFilter


# ---------------------------------------------------------------------------
# Synthetic trial generator
# ---------------------------------------------------------------------------

@dataclass
class TrialResult:
    """Results from one simulation trial."""
    true_positives:   int
    false_positives:  int
    false_negatives:  int
    latency_ms_list:  list[float]

    @property
    def precision(self) -> float:
        d = self.true_positives + self.false_positives
        return self.true_positives / d if d > 0 else 0.0

    @property
    def recall(self) -> float:
        d = self.true_positives + self.false_negatives
        return self.true_positives / d if d > 0 else 0.0

    @property
    def f1(self) -> float:
        p, r = self.precision, self.recall
        return 2 * p * r / (p + r) if (p + r) > 0 else 0.0

    @property
    def mean_latency_ms(self) -> float:
        return sum(self.latency_ms_list) / len(self.latency_ms_list) if self.latency_ms_list else 0.0


def run_trial(cfg: AttributionConfig,
              n_windows: int = 120,
              interference_intensity: float = 0.7,
              rng_seed: int = 42) -> TrialResult:
    """
    Run one simulation trial with known ground truth.

    Ground truth: aggressor_llc causes victim IPC to drop exactly at
    lag = 3 windows after each LLC spike. A detection that correctly
    names aggressor_llc is a TP; any other detection is FP.
    A spike period where no detection fires is FN.
    """
    rng = random.Random(rng_seed)
    WINDOW_NS = int(50e6)
    BASE_IPC  = 2.0
    LLC_SPIKE = 800_000
    LLC_IDLE  = 5_000
    SPIKE_EVERY = 6   # windows

    detector = DegradationDetector(cfg)
    scorer   = CausalScorer(cfg)
    filt     = FalseAttributionFilter(cfg)

    ground_truth_active_windows: set[int] = set()  # window indices where interference is active
    tp = fp = fn = 0
    latencies: list[float] = []
    fired_events: list[DegradationEvent] = []
    detector.on_event = fired_events.append

    base_ns = int(1e9)

    for i in range(n_windows):
        ts = base_ns + i * WINDOW_NS

        is_spike = (i >= 20) and (i % SPIKE_EVERY == 0)
        # Drop lasts 2 windows so burst_threshold is met
        is_drop  = (i >= 23) and (((i - 3) % SPIKE_EVERY == 0) or
                                   ((i - 4) % SPIKE_EVERY == 0))

        if is_drop:
            ground_truth_active_windows.add(i)

        # Add tiny noise to vary std across trials
        noise = 1.0 + 0.008 * math.sin(i * 0.7 + rng_seed)
        victim_ipc = (BASE_IPC * noise * (1.0 - interference_intensity * 0.45)
                      if is_drop else BASE_IPC * noise)

        llc_agg = LLC_SPIKE if is_spike else LLC_IDLE
        mem_agg = int(512 * 1024 * 1024 * (1.0 + 0.05 * math.sin(i * 2.3)))

        def make_w(tid, ipc, llc=0, mem=0):
            w = TenantWindow(tid, 0, ts, ts + WINDOW_NS)
            w.instructions = int(ipc * 1_000_000); w.cycles = 1_000_000
            w.llc_misses = llc; w.mem_bw_bytes = mem
            return w

        for w in [make_w("victim", victim_ipc),
                  make_w("aggressor_llc", BASE_IPC * noise, llc=llc_agg),
                  make_w("aggressor_mem", BASE_IPC * noise, mem=mem_agg)]:
            scorer.ingest_window(w)
            detector.ingest(w)

        # Process fired events inline
        while fired_events:
            event = fired_events.pop(0)
            t0 = time.monotonic()
            candidates = scorer.score(event)
            accepted, _ = filt.filter(candidates)
            lat = (time.monotonic() - t0) * 1000

            # Check if this degradation occurred during a known interference window
            # Match by timestamp: event falls within a ground-truth drop period
            ev_ts = event.window_end_ns
            was_interference = any(
                (base_ns + idx * WINDOW_NS) <= ev_ts <= (base_ns + (idx + 1) * WINDOW_NS)
                for idx in ground_truth_active_windows
            )

            if accepted:
                latencies.append(lat)
                for rec in accepted:
                    if was_interference and rec.aggressor_tenant_id == "aggressor_llc":
                        tp += 1
                    else:
                        fp += 1
            elif was_interference:
                fn += 1

    return TrialResult(
        true_positives  = tp,
        false_positives = fp,
        false_negatives = fn,
        latency_ms_list = latencies,
    )


# ---------------------------------------------------------------------------
# Sweep functions
# ---------------------------------------------------------------------------

@dataclass
class SweepPoint:
    param_name:   str
    param_value:  float
    precision:    float
    recall:       float
    f1:           float
    mean_lat_ms:  float
    n_trials:     int
    meets_baseline_recall:  bool
    meets_baseline_fpr:     bool


def sweep_parameter(
    param: str,
    values: list[float],
    base_cfg: AttributionConfig,
    n_trials: int = 10,
    n_windows: int = 120,
) -> list[SweepPoint]:
    """Sweep one parameter while holding all others at base_cfg defaults."""
    results = []

    for val in values:
        cfg = AttributionConfig(
            ipc_baseline_window_s    = base_cfg.ipc_baseline_window_s,
            ipc_deviation_sigma      = base_cfg.ipc_deviation_sigma,
            min_ipc_drop_fraction    = base_cfg.min_ipc_drop_fraction,
            max_lag_ms               = base_cfg.max_lag_ms,
            lag_resolution_ms        = base_cfg.lag_resolution_ms,
            min_correlation          = base_cfg.min_correlation,
            attribution_window_s     = base_cfg.attribution_window_s,
            mpi_barrier_ipc_floor    = base_cfg.mpi_barrier_ipc_floor,
            min_aggressor_utilization= base_cfg.min_aggressor_utilization,
            confidence_threshold     = base_cfg.confidence_threshold,
        )
        setattr(cfg, param, val)

        trial_results = [
            run_trial(cfg, n_windows=n_windows, rng_seed=seed)
            for seed in range(n_trials)
        ]

        precision  = sum(t.precision for t in trial_results) / n_trials
        recall     = sum(t.recall    for t in trial_results) / n_trials
        f1         = sum(t.f1        for t in trial_results) / n_trials
        all_lats   = [l for t in trial_results for l in t.latency_ms_list]
        mean_lat   = sum(all_lats) / len(all_lats) if all_lats else 0.0

        results.append(SweepPoint(
            param_name  = param,
            param_value = val,
            precision   = precision,
            recall      = recall,
            f1          = f1,
            mean_lat_ms = mean_lat,
            n_trials    = n_trials,
            meets_baseline_recall = recall >= 0.80,
            meets_baseline_fpr    = (1 - precision) <= 0.10,
        ))

        status = "✓" if results[-1].meets_baseline_recall and results[-1].meets_baseline_fpr else "✗"
        print(f"  {param}={val:<8.2f}  "
              f"P={precision:.3f}  R={recall:.3f}  F1={f1:.3f}  "
              f"lat={mean_lat:.1f}ms  {status}")

    return results


# ---------------------------------------------------------------------------
# Parameter sweep definitions
# ---------------------------------------------------------------------------

SWEEPS = {
    "sigma": {
        "param":  "ipc_deviation_sigma",
        "values": [1.0, 1.5, 2.0, 2.5, 3.0],
        "desc":   "IPC deviation threshold (σ)",
    },
    "lag": {
        "param":  "max_lag_ms",
        "values": [50.0, 100.0, 200.0, 300.0, 500.0],
        "desc":   "Maximum causal lag (ms)",
    },
    "correlation": {
        "param":  "min_correlation",
        "values": [0.10, 0.20, 0.30, 0.40, 0.50],
        "desc":   "Minimum Pearson r threshold",
    },
    "confidence": {
        "param":  "confidence_threshold",
        "values": [0.30, 0.40, 0.50, 0.60, 0.70],
        "desc":   "Attribution confidence threshold",
    },
}

BASE_CFG = AttributionConfig(
    ipc_baseline_window_s     = 2.0,
    ipc_deviation_sigma       = 1.5,
    min_ipc_drop_fraction     = 0.05,
    max_lag_ms                = 300.0,
    lag_resolution_ms         = 50.0,
    min_correlation           = 0.20,
    attribution_window_s      = 2.0,
    mpi_barrier_ipc_floor     = 0.05,
    min_aggressor_utilization = 0.05,
    confidence_threshold      = 0.30,
)


# ---------------------------------------------------------------------------
# Output formatting
# ---------------------------------------------------------------------------

def print_sweep_table(points: list[SweepPoint], desc: str) -> None:
    print(f"\n{'─'*72}")
    print(f"  {desc}")
    print(f"{'─'*72}")
    print(f"  {'Value':>8}  {'Precision':>10}  {'Recall':>8}  {'F1':>8}  "
          f"{'Lat(ms)':>8}  {'Status':>8}")
    print(f"  {'─'*8}  {'─'*10}  {'─'*8}  {'─'*8}  {'─'*8}  {'─'*8}")
    for p in points:
        ok = p.meets_baseline_recall and p.meets_baseline_fpr
        status = "PASS" if ok else "fail"
        print(f"  {p.param_value:>8.2f}  {p.precision:>10.3f}  {p.recall:>8.3f}  "
              f"{p.f1:>8.3f}  {p.mean_lat_ms:>8.1f}  {status:>8}")
    print()

    # Best operating point
    valid = [p for p in points if p.meets_baseline_recall and p.meets_baseline_fpr]
    if valid:
        best = max(valid, key=lambda p: p.f1)
        print(f"  ↳ Best operating point: {p.param_name}={best.param_value:.2f} "
              f"(F1={best.f1:.3f})")
    else:
        print(f"  ↳ No point meets both baseline targets (recall≥0.80, FPR≤0.10)")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Attribution system sensitivity sweep")
    parser.add_argument("--param",    choices=list(SWEEPS) + ["all"], default="sigma",
                        help="Parameter to sweep (default: sigma)")
    parser.add_argument("--n-trials", type=int, default=10,
                        help="Trials per parameter value (default: 10)")
    parser.add_argument("--n-windows",type=int, default=120,
                        help="Windows per trial (default: 120)")
    parser.add_argument("--output",   type=str, default=None,
                        help="Write JSON results to file")
    args = parser.parse_args()

    params_to_run = list(SWEEPS.keys()) if args.param == "all" else [args.param]

    print(f"\nSensitivity Sweep — {args.n_trials} trials × {args.n_windows} windows each")
    print(f"Baseline targets: Recall ≥ 0.80, FPR ≤ 0.10")

    all_results: dict[str, list[SweepPoint]] = {}
    for param_key in params_to_run:
        sweep_def = SWEEPS[param_key]
        print(f"\n{'='*72}")
        print(f"  Sweeping: {sweep_def['desc']}")
        print(f"  Parameter: {sweep_def['param']}")
        points = sweep_parameter(
            param     = sweep_def["param"],
            values    = sweep_def["values"],
            base_cfg  = BASE_CFG,
            n_trials  = args.n_trials,
            n_windows = args.n_windows,
        )
        print_sweep_table(points, sweep_def["desc"])
        all_results[param_key] = points

    if args.output:
        data = {
            k: [asdict(p) for p in pts]
            for k, pts in all_results.items()
        }
        with open(args.output, "w") as f:
            json.dump(data, f, indent=2)
        print(f"Results written to {args.output}")


if __name__ == "__main__":
    main()
