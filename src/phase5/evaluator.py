#!/usr/bin/env python3
"""
phase5/evaluator.py
--------------------
Phase 5 Task 3: End-to-end system evaluation.

Produces all metrics defined in the research plan (Section 5, Success Metrics):
  - Attribution accuracy   (precision, recall, F1 vs ground truth)
  - False attribution rate (FP / (TP + FP))
  - Attribution latency    (event-detected → record-emitted, e2e)
  - Collector CPU overhead (vs uninstrumented baseline)
  - Collector memory overhead (RSS)
  - Post-enforcement IPC recovery
  - Aggregator scaling throughput

Input:
  - Ground truth JSONL log (from ground_truth.py)
  - Attribution JSONL log  (from ground_truth.py --attr-log)
  - System metrics JSONL   (from collector_daemon stats)
  - Optional enforcement log

Output: JSON report + terminal table

Usage:
    python3 phase5/evaluator.py \\
        --gt-log /tmp/gt.jsonl \\
        --attr-log /tmp/attr.jsonl \\
        --sys-log /tmp/sys_metrics.jsonl \\
        --output /tmp/eval_report.json
"""

from __future__ import annotations
import argparse
import json
import math
import os
import statistics
import sys
import time
from collections import defaultdict
from dataclasses import dataclass, asdict, field
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).parent.parent))
from common.utils import setup_logging
from phase5.ground_truth import (
    load_gt_log, gt_events_to_windows, compute_accuracy, ConfusionMatrix
)

log = setup_logging()


# ---------------------------------------------------------------------------
# Metric dataclasses (one per research plan success metric)
# ---------------------------------------------------------------------------

@dataclass
class AccuracyMetrics:
    true_positives:    int
    false_positives:   int
    false_negatives:   int
    precision:         float
    recall:            float
    f1:                float
    false_attr_rate:   float   # FP / (TP + FP)

    # Pass/fail against research plan targets
    baseline_target_recall: float = 0.80
    stretch_target_recall:  float = 0.90
    baseline_target_fpr:    float = 0.10
    stretch_target_fpr:     float = 0.05

    @property
    def meets_baseline(self) -> bool:
        return (self.recall >= self.baseline_target_recall and
                self.false_attr_rate <= self.baseline_target_fpr)

    @property
    def meets_stretch(self) -> bool:
        return (self.recall >= self.stretch_target_recall and
                self.false_attr_rate <= self.stretch_target_fpr)


@dataclass
class LatencyMetrics:
    samples:            list[float]   # e2e latency in ms for each attribution
    mean_ms:            float
    p50_ms:             float
    p95_ms:             float
    p99_ms:             float
    max_ms:             float

    baseline_target_ms: float = 100.0
    stretch_target_ms:  float = 50.0

    @property
    def meets_baseline(self) -> bool:
        return self.p99_ms <= self.baseline_target_ms

    @property
    def meets_stretch(self) -> bool:
        return self.p99_ms <= self.stretch_target_ms


@dataclass
class OverheadMetrics:
    baseline_cpu_pct:   float   # CPU% without collector
    instrumented_cpu_pct: float # CPU% with collector running
    cpu_overhead_pct:   float   # Difference
    baseline_rss_mb:    float
    instrumented_rss_mb:float
    rss_overhead_mb:    float

    baseline_target_cpu_pct: float = 2.0
    stretch_target_cpu_pct:  float = 1.0

    @property
    def meets_baseline(self) -> bool:
        return self.cpu_overhead_pct <= self.baseline_target_cpu_pct

    @property
    def meets_stretch(self) -> bool:
        return self.cpu_overhead_pct <= self.stretch_target_cpu_pct


@dataclass
class EnforcementMetrics:
    victim_ipc_before:        float
    victim_ipc_after:         float
    ipc_recovery_fraction:    float   # (after - before) / (baseline - before)
    enforcement_actions:      int
    revert_actions:           int
    mean_enforcement_lat_ms:  float

    baseline_target_recovery: float = 0.50
    stretch_target_recovery:  float = 0.75

    @property
    def meets_baseline(self) -> bool:
        return self.ipc_recovery_fraction >= self.baseline_target_recovery


@dataclass
class ScalingMetrics:
    node_counts:        list[int]
    throughputs_hz:     list[float]   # Attribution records/s at each node count
    bottleneck_nodes:   int           # Node count at which throughput saturates

    baseline_target_nodes: int = 64
    stretch_target_nodes:  int = 256

    @property
    def meets_baseline(self) -> bool:
        return self.bottleneck_nodes >= self.baseline_target_nodes


@dataclass
class EvaluationReport:
    accuracy:    Optional[AccuracyMetrics]    = None
    latency:     Optional[LatencyMetrics]     = None
    overhead:    Optional[OverheadMetrics]    = None
    enforcement: Optional[EnforcementMetrics] = None
    scaling:     Optional[ScalingMetrics]     = None
    generated_at: str = field(default_factory=lambda: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))


# ---------------------------------------------------------------------------
# Metric computation helpers
# ---------------------------------------------------------------------------

def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = int(len(s) * p / 100)
    return s[min(idx, len(s) - 1)]


def compute_latency_metrics(attr_records: list[dict]) -> LatencyMetrics:
    """
    Extract end-to-end latency from attribution records.
    Latency = attributed_at_ns - degradation.detected_at_ns
    (Records store this as a field if the attribution engine logged it.)
    """
    latencies_ms = []
    for rec in attr_records:
        if "e2e_latency_ms" in rec:
            latencies_ms.append(rec["e2e_latency_ms"])
        elif "attributed_at_ns" in rec and "detected_at_ns" in rec:
            lat = (rec["attributed_at_ns"] - rec["detected_at_ns"]) / 1e6
            if 0 < lat < 60_000:  # sanity: 0–60s
                latencies_ms.append(lat)

    if not latencies_ms:
        return LatencyMetrics(
            samples=[], mean_ms=0, p50_ms=0, p95_ms=0, p99_ms=0, max_ms=0
        )

    return LatencyMetrics(
        samples  = latencies_ms,
        mean_ms  = statistics.mean(latencies_ms),
        p50_ms   = _percentile(latencies_ms, 50),
        p95_ms   = _percentile(latencies_ms, 95),
        p99_ms   = _percentile(latencies_ms, 99),
        max_ms   = max(latencies_ms),
    )


def compute_overhead_metrics(sys_log_path: Optional[str]) -> OverheadMetrics:
    """
    Parse system metrics log (CPU%, RSS) from the collector daemon.
    Falls back to current /proc/self stats if no log available.
    """
    if sys_log_path and Path(sys_log_path).exists():
        records = [json.loads(l) for l in open(sys_log_path) if l.strip()]
        baseline     = [r for r in records if r.get("phase") == "baseline"]
        instrumented = [r for r in records if r.get("phase") == "instrumented"]

        def mean_field(recs, field):
            vals = [r[field] for r in recs if field in r]
            return statistics.mean(vals) if vals else 0.0

        baseline_cpu = mean_field(baseline, "cpu_pct")
        instr_cpu    = mean_field(instrumented, "cpu_pct")
        baseline_rss = mean_field(baseline, "rss_mb")
        instr_rss    = mean_field(instrumented, "rss_mb")
    else:
        # Probe current process as proxy
        import psutil
        p = psutil.Process()
        baseline_cpu = 0.0
        instr_cpu    = p.cpu_percent(interval=0.5)
        baseline_rss = 0.0
        instr_rss    = p.memory_info().rss / (1024 * 1024)

    return OverheadMetrics(
        baseline_cpu_pct      = baseline_cpu,
        instrumented_cpu_pct  = instr_cpu,
        cpu_overhead_pct      = max(0.0, instr_cpu - baseline_cpu),
        baseline_rss_mb       = baseline_rss,
        instrumented_rss_mb   = instr_rss,
        rss_overhead_mb       = max(0.0, instr_rss - baseline_rss),
    )


def compute_enforcement_metrics(enforcement_log: Optional[str]) -> Optional[EnforcementMetrics]:
    if not enforcement_log or not Path(enforcement_log).exists():
        return None

    records = [json.loads(l) for l in open(enforcement_log) if l.strip()]
    ipc_before_vals = [r["victim_ipc_before"] for r in records if "victim_ipc_before" in r]
    ipc_after_vals  = [r["victim_ipc_after"]  for r in records if "victim_ipc_after" in r]
    lats = [r.get("enforcement_lat_ms", 0) for r in records]

    if not ipc_before_vals:
        return None

    ipc_before = statistics.mean(ipc_before_vals)
    ipc_after  = statistics.mean(ipc_after_vals) if ipc_after_vals else ipc_before
    baseline   = max(r.get("baseline_ipc", ipc_before) for r in records)
    recovery   = (ipc_after - ipc_before) / max(baseline - ipc_before, 1e-9)

    return EnforcementMetrics(
        victim_ipc_before       = ipc_before,
        victim_ipc_after        = ipc_after,
        ipc_recovery_fraction   = max(0.0, min(1.0, recovery)),
        enforcement_actions     = sum(1 for r in records if r.get("type") == "apply"),
        revert_actions          = sum(1 for r in records if r.get("type") == "revert"),
        mean_enforcement_lat_ms = statistics.mean(lats) if lats else 0.0,
    )


# ---------------------------------------------------------------------------
# Report printer
# ---------------------------------------------------------------------------

PASS  = "\033[32m✓\033[0m"
FAIL  = "\033[31m✗\033[0m"
NA    = "\033[37m–\033[0m"

def _check(ok: Optional[bool]) -> str:
    if ok is None:
        return NA
    return PASS if ok else FAIL


def print_report(report: EvaluationReport) -> None:
    print("\n" + "="*68)
    print("  LANCE — Evaluation Report")
    print(f"  {report.generated_at}")
    print("="*68)

    if a := report.accuracy:
        print(f"\n── Accuracy ─────────────────────────────────────────────────")
        print(f"  TP={a.true_positives}  FP={a.false_positives}  FN={a.false_negatives}")
        print(f"  Precision:       {a.precision:.3f}")
        print(f"  Recall:          {a.recall:.3f}  "
              f"[baseline≥{a.baseline_target_recall}  stretch≥{a.stretch_target_recall}]  "
              f"{_check(a.meets_baseline)} / {_check(a.meets_stretch)}")
        print(f"  False attr rate: {a.false_attr_rate:.3f}  "
              f"[baseline≤{a.baseline_target_fpr}  stretch≤{a.stretch_target_fpr}]")
        print(f"  F1:              {a.f1:.3f}")

    if l := report.latency:
        print(f"\n── Attribution Latency ──────────────────────────────────────")
        print(f"  Mean:  {l.mean_ms:.1f} ms")
        print(f"  P50:   {l.p50_ms:.1f} ms")
        print(f"  P95:   {l.p95_ms:.1f} ms")
        print(f"  P99:   {l.p99_ms:.1f} ms  "
              f"[baseline≤{l.baseline_target_ms}  stretch≤{l.stretch_target_ms}]  "
              f"{_check(l.meets_baseline)} / {_check(l.meets_stretch)}")
        print(f"  Max:   {l.max_ms:.1f} ms  (n={len(l.samples)})")

    if o := report.overhead:
        print(f"\n── Collector Overhead ───────────────────────────────────────")
        print(f"  CPU baseline:    {o.baseline_cpu_pct:.2f}%")
        print(f"  CPU instrumented:{o.instrumented_cpu_pct:.2f}%")
        print(f"  CPU overhead:    {o.cpu_overhead_pct:.2f}%  "
              f"[baseline≤{o.baseline_target_cpu_pct}  stretch≤{o.stretch_target_cpu_pct}]  "
              f"{_check(o.meets_baseline)} / {_check(o.meets_stretch)}")
        print(f"  RSS overhead:    {o.rss_overhead_mb:.1f} MB")

    if e := report.enforcement:
        print(f"\n── Enforcement Recovery ─────────────────────────────────────")
        print(f"  IPC before:      {e.victim_ipc_before:.3f}")
        print(f"  IPC after:       {e.victim_ipc_after:.3f}")
        print(f"  Recovery:        {e.ipc_recovery_fraction*100:.1f}%  "
              f"[baseline≥{e.baseline_target_recovery*100:.0f}%]  "
              f"{_check(e.meets_baseline)}")
        print(f"  Actions applied: {e.enforcement_actions}")

    if s := report.scaling:
        print(f"\n── Scaling ──────────────────────────────────────────────────")
        for n, t in zip(s.node_counts, s.throughputs_hz):
            print(f"  {n:4d} nodes:  {t:,.0f} attr/s")
        print(f"  Bottleneck:  {s.bottleneck_nodes} nodes  "
              f"[baseline≥{s.baseline_target_nodes}]  {_check(s.meets_baseline)}")

    print("\n" + "="*68)

    # Summary line
    passes = []
    if report.accuracy:    passes.append(report.accuracy.meets_baseline)
    if report.latency:     passes.append(report.latency.meets_baseline)
    if report.overhead:    passes.append(report.overhead.meets_baseline)
    if report.enforcement: passes.append(report.enforcement.meets_baseline)
    if passes:
        n_pass = sum(passes)
        print(f"  BASELINE targets met: {n_pass}/{len(passes)}")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="LANCE evaluator")
    parser.add_argument("--gt-log",          type=str, default=None)
    parser.add_argument("--attr-log",        type=str, default=None)
    parser.add_argument("--sys-log",         type=str, default=None)
    parser.add_argument("--enforcement-log", type=str, default=None)
    parser.add_argument("--output",          type=str, default=None)
    args = parser.parse_args()

    report = EvaluationReport()

    # Accuracy
    if args.gt_log and args.attr_log:
        if Path(args.gt_log).exists() and Path(args.attr_log).exists():
            gt_events    = load_gt_log(args.gt_log)
            gt_windows   = gt_events_to_windows(gt_events)
            attr_records = [json.loads(l) for l in open(args.attr_log) if l.strip()]
            cm, _        = compute_accuracy(gt_windows, attr_records)
            tp, fp, fn   = cm.true_positives, cm.false_positives, cm.false_negatives
            report.accuracy = AccuracyMetrics(
                true_positives  = tp,
                false_positives = fp,
                false_negatives = fn,
                precision       = cm.precision,
                recall          = cm.recall,
                f1              = cm.f1,
                false_attr_rate = fp / max(tp + fp, 1),
            )

    # Latency
    if args.attr_log and Path(args.attr_log).exists():
        attr_records = [json.loads(l) for l in open(args.attr_log) if l.strip()]
        report.latency = compute_latency_metrics(attr_records)

    # Overhead
    report.overhead = compute_overhead_metrics(args.sys_log)

    # Enforcement
    report.enforcement = compute_enforcement_metrics(args.enforcement_log)

    print_report(report)

    if args.output:
        def _default(obj):
            if hasattr(obj, '__dict__'):
                return obj.__dict__
            return str(obj)
        with open(args.output, "w") as f:
            json.dump(asdict(report), f, indent=2, default=str)
        print(f"\nReport written to {args.output}")


if __name__ == "__main__":
    main()
