#!/usr/bin/env python3
"""
phase5/ground_truth.py
-----------------------
Phase 5 Task 2: Ground truth injection and recording for attribution accuracy measurement.

Injects known interference at controlled rates and records:
  - Exactly when interference was active (from interference_injector JSONL log)
  - Which resource was targeted
  - Intensity at each moment

Then reads the attribution engine's output and computes:
  - True positives:  attribution fired, interference was active
  - False positives: attribution fired, no interference was active
  - False negatives: interference was active, no attribution fired
  - True negatives:  no attribution, no interference (not directly measurable)

This feeds the Phase 5 evaluator (evaluator.py).

Usage:
    # Inject LLC interference and record ground truth
    python3 phase5/ground_truth.py --resource llc --intensity 0.7 --duration 120 \\
        --gt-log /tmp/gt.jsonl --attr-log /tmp/attr.jsonl

    # Read both logs and produce accuracy report
    python3 phase5/ground_truth.py --evaluate \\
        --gt-log /tmp/gt.jsonl --attr-log /tmp/attr.jsonl
"""

from __future__ import annotations
import argparse
import json
import signal
import socket
import struct
import sys
import threading
import time
import pickle
from collections import defaultdict
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).parent.parent))
from common.models import AttributionRecord
from common.utils import setup_logging, monotonic_ns

log = setup_logging()


# ---------------------------------------------------------------------------
# Ground truth event model
# ---------------------------------------------------------------------------

@dataclass
class GTEvent:
    timestamp_ns: int
    resource:     str
    intensity:    float
    event_type:   str   # "start" | "stop" | "pulse_on" | "pulse_off"


@dataclass
class GTWindow:
    """A contiguous period where interference was active."""
    resource:   str
    intensity:  float
    start_ns:   int
    end_ns:     int


def load_gt_log(path: str) -> list[GTEvent]:
    events = []
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            d = json.loads(line)
            events.append(GTEvent(**d))
    return sorted(events, key=lambda e: e.timestamp_ns)


def gt_events_to_windows(events: list[GTEvent]) -> list[GTWindow]:
    """Convert start/stop event pairs into interference windows."""
    windows = []
    active: dict[str, tuple[int, float]] = {}  # resource → (start_ns, intensity)

    for ev in events:
        if ev.event_type in ("start", "pulse_on"):
            active[ev.resource] = (ev.timestamp_ns, ev.intensity)
        elif ev.event_type in ("stop", "pulse_off"):
            if ev.resource in active:
                start_ns, intensity = active.pop(ev.resource)
                windows.append(GTWindow(
                    resource  = ev.resource,
                    intensity = intensity,
                    start_ns  = start_ns,
                    end_ns    = ev.timestamp_ns,
                ))
    # Close any still-open windows
    for resource, (start_ns, intensity) in active.items():
        windows.append(GTWindow(
            resource  = resource,
            intensity = intensity,
            start_ns  = start_ns,
            end_ns    = monotonic_ns(),
        ))
    return windows


# ---------------------------------------------------------------------------
# Attribution log writer (records live attribution output)
# ---------------------------------------------------------------------------

class AttributionLogger:
    """
    Connects to the attribution engine socket and logs all AttributionRecords
    to a JSONL file for offline evaluation.
    """

    def __init__(self, engine_socket: str, log_path: str) -> None:
        self._socket_path = engine_socket
        self._log_path    = log_path
        self._running     = False
        self._thread: Optional[threading.Thread] = None
        self._records: list[dict] = []

    def start(self) -> None:
        self._running = True
        self._thread = threading.Thread(target=self._read_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._running = False
        if self._thread:
            self._thread.join(timeout=3.0)

    def _read_loop(self) -> None:
        with open(self._log_path, "w") as f:
            while self._running:
                try:
                    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
                        s.connect(self._socket_path)
                        s.settimeout(1.0)
                        while self._running:
                            try:
                                header = self._recv_exactly(s, 4)
                                if not header:
                                    break
                                (length,) = struct.unpack(">I", header)
                                data = self._recv_exactly(s, length)
                                if not data:
                                    break
                                record: AttributionRecord = pickle.loads(data)
                                entry = self._record_to_dict(record)
                                f.write(json.dumps(entry) + "\n")
                                f.flush()
                                self._records.append(entry)
                            except socket.timeout:
                                continue
                except (ConnectionRefusedError, FileNotFoundError):
                    time.sleep(1.0)

    @staticmethod
    def _record_to_dict(r: AttributionRecord) -> dict:
        return {
            "attributed_at_ns":    r.attributed_at_ns,
            "victim_tenant_id":    r.victim_tenant_id,
            "aggressor_tenant_id": r.aggressor_tenant_id,
            "resource_type":       r.resource_type.name,
            "attribution_score":   r.attribution_score,
            "confidence":          r.confidence,
            "lag_ms":              r.lag_ms,
            "ipc_drop_fraction":   r.degradation_event.ipc_drop_fraction,
            "z_score":             r.degradation_event.z_score,
        }

    @staticmethod
    def _recv_exactly(s, n):
        buf = bytearray()
        while len(buf) < n:
            chunk = s.recv(n - len(buf))
            if not chunk:
                return None
            buf.extend(chunk)
        return bytes(buf)

    @property
    def records(self) -> list[dict]:
        return list(self._records)


# ---------------------------------------------------------------------------
# Accuracy computation
# ---------------------------------------------------------------------------

RESOURCE_MAP = {
    "llc":     "LLC",
    "membw":   "MEMORY_BW",
    "compute": "COMPUTE_IPC",
}

TOLERANCE_NS = 5_000_000_000   # 5 second tolerance: attribution may lag ground truth


@dataclass
class ConfusionMatrix:
    true_positives:  int = 0
    false_positives: int = 0
    false_negatives: int = 0

    @property
    def precision(self) -> float:
        denom = self.true_positives + self.false_positives
        return self.true_positives / denom if denom > 0 else 0.0

    @property
    def recall(self) -> float:
        denom = self.true_positives + self.false_negatives
        return self.true_positives / denom if denom > 0 else 0.0

    @property
    def f1(self) -> float:
        p, r = self.precision, self.recall
        return 2 * p * r / (p + r) if (p + r) > 0 else 0.0


def compute_accuracy(
    gt_windows:  list[GTWindow],
    attr_records: list[dict],
) -> tuple[ConfusionMatrix, list[dict]]:
    """
    Match attribution records against ground truth windows.

    A record is a TRUE POSITIVE if:
      - An interference window was active within TOLERANCE_NS of the attribution
      - The attributed resource matches the injected resource

    A ground truth window is a FALSE NEGATIVE if:
      - No attribution record fires during or within TOLERANCE_NS of the window
    """
    cm = ConfusionMatrix()
    details = []

    for rec in attr_records:
        ts  = rec["attributed_at_ns"]
        res = rec["resource_type"]

        # Find any GT window that overlaps within tolerance
        matched = False
        for w in gt_windows:
            gt_resource = RESOURCE_MAP.get(w.resource, w.resource.upper())
            if gt_resource != res:
                continue
            if (w.start_ns - TOLERANCE_NS) <= ts <= (w.end_ns + TOLERANCE_NS):
                matched = True
                break

        if matched:
            cm.true_positives += 1
            details.append({"record": rec, "match": "TP"})
        else:
            cm.false_positives += 1
            details.append({"record": rec, "match": "FP"})

    for w in gt_windows:
        gt_resource = RESOURCE_MAP.get(w.resource, w.resource.upper())
        # Was there any attribution during or near this window?
        attributed = any(
            rec["resource_type"] == gt_resource and
            (w.start_ns - TOLERANCE_NS) <= rec["attributed_at_ns"] <= (w.end_ns + TOLERANCE_NS)
            for rec in attr_records
        )
        if not attributed:
            cm.false_negatives += 1
            details.append({"window": asdict(w), "match": "FN"})

    return cm, details


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Ground truth injection and accuracy evaluation")
    parser.add_argument("--resource",   choices=["llc", "membw", "compute"], default="llc")
    parser.add_argument("--intensity",  type=float, default=0.7)
    parser.add_argument("--duration",   type=float, default=120.0)
    parser.add_argument("--gt-log",     type=str,   default="/tmp/gt.jsonl")
    parser.add_argument("--attr-log",   type=str,   default="/tmp/attr.jsonl")
    parser.add_argument("--attr-socket",type=str,   default="/tmp/lance_engine.sock")
    parser.add_argument("--evaluate",   action="store_true",
                        help="Evaluate existing logs instead of injecting")
    args = parser.parse_args()

    if args.evaluate:
        # Evaluate mode: load logs and compute accuracy
        if not Path(args.gt_log).exists():
            print(f"GT log not found: {args.gt_log}")
            sys.exit(1)
        if not Path(args.attr_log).exists():
            print(f"Attribution log not found: {args.attr_log}")
            sys.exit(1)

        gt_events = load_gt_log(args.gt_log)
        gt_windows = gt_events_to_windows(gt_events)
        attr_records = [json.loads(l) for l in open(args.attr_log) if l.strip()]

        cm, details = compute_accuracy(gt_windows, attr_records)
        print(f"\nAccuracy Results ({args.gt_log} vs {args.attr_log})")
        print(f"  True positives:  {cm.true_positives}")
        print(f"  False positives: {cm.false_positives}")
        print(f"  False negatives: {cm.false_negatives}")
        print(f"  Precision:       {cm.precision:.3f}")
        print(f"  Recall:          {cm.recall:.3f}")
        print(f"  F1:              {cm.f1:.3f}")
        return

    # Injection mode: run injector + capture attributions simultaneously
    from phase0.interference_injector import INJECTORS, GroundTruthLogger

    gt_logger = GroundTruthLogger(args.gt_log)
    attr_logger = AttributionLogger(args.attr_socket, args.attr_log)
    attr_logger.start()

    def _shutdown(sig, frame):
        gt_logger.close()
        attr_logger.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, _shutdown)

    injector = INJECTORS[args.resource](args.intensity)
    gt_logger.log(args.resource, args.intensity, "start")
    injector.start()
    print(f"Injecting {args.resource} at {args.intensity:.2f} for {args.duration}s ...")
    time.sleep(args.duration)
    injector.stop()
    gt_logger.log(args.resource, 0.0, "stop")
    gt_logger.close()
    attr_logger.stop()

    print(f"Ground truth log: {args.gt_log}")
    print(f"Attribution log:  {args.attr_log}")
    print(f"Attribution records captured: {len(attr_logger.records)}")


if __name__ == "__main__":
    main()
