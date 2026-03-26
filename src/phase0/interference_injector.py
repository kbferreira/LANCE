#!/usr/bin/env python3
"""
phase0/interference_injector.py
--------------------------------
Phase 0 Task 2: Synthetic interference injector for ground-truth experiments.

Creates a controllable "aggressor" process that consumes a target fraction of:
  - Last-level cache  (LLC thrashing via pointer chase)
  - Memory bandwidth  (streaming reads/writes via numpy)
  - CPU compute       (DGEMM via numpy/BLAS)

The injector is designed to run alongside a "victim" workload so the
attribution engine's accuracy can be measured against known ground truth.

Usage:
    # Inject 50% LLC pressure for 30 seconds
    python3 phase0/interference_injector.py --resource llc --intensity 0.5 --duration 30

    # Inject 70% memory bandwidth pressure
    python3 phase0/interference_injector.py --resource membw --intensity 0.7 --duration 60

    # Inject pulsed interference (10s on / 10s off) for 5 cycles
    python3 phase0/interference_injector.py --resource llc --intensity 0.8 \\
        --mode pulse --pulse-on 10 --pulse-off 10 --cycles 5

    # Record ground truth log for attribution validation
    python3 phase0/interference_injector.py --resource membw --intensity 0.6 \\
        --ground-truth-log /tmp/gt_membw.jsonl
"""

from __future__ import annotations
import argparse
import ctypes
import json
import math
import os
import signal
import sys
import time
import threading
from dataclasses import dataclass, asdict
from typing import Optional

try:
    import numpy as np
    HAS_NUMPY = True
except ImportError:
    HAS_NUMPY = False
    print("[WARN] numpy not available — memory BW injection degraded", file=sys.stderr)


# ---------------------------------------------------------------------------
# Ground truth event log
# ---------------------------------------------------------------------------

@dataclass
class GroundTruthEvent:
    """Written to the JSONL log so the evaluator knows exactly when
    interference was active and at what intensity."""
    timestamp_ns:   int
    resource:       str     # "llc" | "membw" | "compute" | "none"
    intensity:      float   # 0.0–1.0
    pid:            int
    event_type:     str     # "start" | "stop" | "pulse_on" | "pulse_off"


class GroundTruthLogger:
    def __init__(self, path: Optional[str]) -> None:
        self._path = path
        self._fh = open(path, "w") if path else None

    def log(self, resource: str, intensity: float, event_type: str) -> None:
        ev = GroundTruthEvent(
            timestamp_ns = time.monotonic_ns(),
            resource     = resource,
            intensity    = intensity,
            pid          = os.getpid(),
            event_type   = event_type,
        )
        if self._fh:
            self._fh.write(json.dumps(asdict(ev)) + "\n")
            self._fh.flush()
        print(f"[GT] {event_type:10s}  resource={resource:8s}  intensity={intensity:.2f}  "
              f"ts={ev.timestamp_ns}")

    def close(self) -> None:
        if self._fh:
            self._fh.close()


# ---------------------------------------------------------------------------
# Interference engines
# ---------------------------------------------------------------------------

class LLCThrashInjector:
    """
    Evicts LLC contents via a pointer-chasing random walk over a buffer
    larger than the LLC. Intensity controls what fraction of LLC capacity
    is thrashed per second (approximated by walk speed).

    LLC size is auto-detected from /sys/devices/system/cpu/cpu0/cache/.
    """

    DEFAULT_LLC_SIZE_MB = 32  # fallback if detection fails

    def __init__(self, intensity: float) -> None:
        self.intensity  = intensity
        self._running   = False
        self._thread: Optional[threading.Thread] = None
        self._llc_bytes = self._detect_llc_bytes()
        # Buffer is 2x LLC to guarantee eviction
        self._buf_bytes = int(self._llc_bytes * 2 * max(intensity, 0.1))
        self._buf_bytes = max(self._buf_bytes, 1 << 22)  # at least 4 MB

    @staticmethod
    def _detect_llc_bytes() -> int:
        base = "/sys/devices/system/cpu/cpu0/cache"
        try:
            for i in range(8):
                level = open(f"{base}/index{i}/level").read().strip()
                ltype = open(f"{base}/index{i}/type").read().strip()
                if int(level) >= 3 or ltype == "Unified":
                    size_str = open(f"{base}/index{i}/size").read().strip()
                    if size_str.endswith("K"):
                        return int(size_str[:-1]) * 1024
                    elif size_str.endswith("M"):
                        return int(size_str[:-1]) * 1024 * 1024
        except (FileNotFoundError, ValueError, IndexError):
            pass
        return LLCThrashInjector.DEFAULT_LLC_SIZE_MB * 1024 * 1024

    def _thrash_loop(self) -> None:
        """Pointer-chase random walk — cache-unfriendly by design."""
        n = self._buf_bytes // 8  # array of int64
        if HAS_NUMPY:
            buf = np.arange(n, dtype=np.int64)
            np.random.shuffle(buf)  # random permutation for pointer chase
            idx = 0
            target_ns_per_iter = int(1e9 / (self.intensity * 1e7))  # rough rate limit
            while self._running:
                for _ in range(10_000):
                    idx = buf[idx % n]
                time.sleep(max(0, target_ns_per_iter / 1e9 - 0.0001))
        else:
            # Pure Python fallback — less effective but functional
            import random
            buf = list(range(n))
            random.shuffle(buf)
            idx = 0
            while self._running:
                for _ in range(1000):
                    idx = buf[idx % n]

    def start(self) -> None:
        self._running = True
        self._thread = threading.Thread(target=self._thrash_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._running = False
        if self._thread:
            self._thread.join(timeout=2.0)


class MemBWInjector:
    """
    Saturates memory bandwidth via streaming reads/writes (like STREAM benchmark).
    Intensity controls the fraction of threads dedicated to the stream,
    bounded by available DRAM bandwidth.
    """

    def __init__(self, intensity: float) -> None:
        self.intensity = intensity
        self._running  = False
        self._threads: list[threading.Thread] = []
        # Scale thread count with intensity; at least 1, at most cpu_count
        import psutil
        ncpu = psutil.cpu_count(logical=False) or 4
        self._nthreads = max(1, int(ncpu * intensity))
        # 256 MB working set per thread — larger than LLC
        self._array_size = (256 * 1024 * 1024) // 8

    def _stream_loop(self) -> None:
        if HAS_NUMPY:
            a = np.ones(self._array_size, dtype=np.float64)
            b = np.ones(self._array_size, dtype=np.float64)
            scalar = 2.5
            while self._running:
                # TRIAD: a = b + scalar * a  (loads both, stores a)
                a[:] = b + scalar * a
        else:
            arr = [1.0] * min(self._array_size, 1_000_000)
            while self._running:
                for i in range(len(arr)):
                    arr[i] = arr[i] * 2.5 + 1.0

    def start(self) -> None:
        self._running = True
        for _ in range(self._nthreads):
            t = threading.Thread(target=self._stream_loop, daemon=True)
            t.start()
            self._threads.append(t)

    def stop(self) -> None:
        self._running = False
        for t in self._threads:
            t.join(timeout=2.0)
        self._threads.clear()


class ComputeInjector:
    """
    Injects CPU compute pressure via DGEMM (matrix multiply via numpy/BLAS).
    Used to create workload-internal IPC variation that the attribution model
    must NOT misattribute as interference.
    """

    def __init__(self, intensity: float) -> None:
        self.intensity = intensity
        self._running  = False
        self._thread: Optional[threading.Thread] = None
        self._matrix_size = int(500 * math.sqrt(intensity))  # scale work with intensity

    def _compute_loop(self) -> None:
        if HAS_NUMPY:
            n = self._matrix_size
            A = np.random.rand(n, n).astype(np.float64)
            B = np.random.rand(n, n).astype(np.float64)
            while self._running:
                np.dot(A, B)
        else:
            # scalar multiply fallback
            n = 100
            mat = [[float(i * j) for j in range(n)] for i in range(n)]
            while self._running:
                [[sum(mat[i][k] * mat[k][j] for k in range(n))
                  for j in range(n)] for i in range(n)]

    def start(self) -> None:
        self._running = True
        self._thread = threading.Thread(target=self._compute_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._running = False
        if self._thread:
            self._thread.join(timeout=2.0)


# ---------------------------------------------------------------------------
# Injector factory
# ---------------------------------------------------------------------------

INJECTORS = {
    "llc":     LLCThrashInjector,
    "membw":   MemBWInjector,
    "compute": ComputeInjector,
}


# ---------------------------------------------------------------------------
# Injection modes
# ---------------------------------------------------------------------------

def run_continuous(resource: str, intensity: float, duration: float,
                   gt_logger: GroundTruthLogger) -> None:
    injector = INJECTORS[resource](intensity)
    gt_logger.log(resource, intensity, "start")
    injector.start()
    try:
        time.sleep(duration)
    finally:
        injector.stop()
        gt_logger.log(resource, 0.0, "stop")


def run_pulsed(resource: str, intensity: float, pulse_on_s: float,
               pulse_off_s: float, cycles: int,
               gt_logger: GroundTruthLogger) -> None:
    for cycle in range(cycles):
        print(f"Cycle {cycle+1}/{cycles}: ON for {pulse_on_s}s")
        injector = INJECTORS[resource](intensity)
        gt_logger.log(resource, intensity, "pulse_on")
        injector.start()
        time.sleep(pulse_on_s)
        injector.stop()
        gt_logger.log(resource, 0.0, "pulse_off")
        print(f"Cycle {cycle+1}/{cycles}: OFF for {pulse_off_s}s")
        if cycle < cycles - 1:
            time.sleep(pulse_off_s)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Synthetic HPC interference injector for ground-truth experiments"
    )
    parser.add_argument("--resource",  choices=["llc", "membw", "compute"],
                        default="llc", help="Resource to contend for")
    parser.add_argument("--intensity", type=float, default=0.5,
                        help="Interference intensity 0.0–1.0")
    parser.add_argument("--duration",  type=float, default=60.0,
                        help="Duration in seconds (continuous mode)")
    parser.add_argument("--mode",      choices=["continuous", "pulse"],
                        default="continuous")
    parser.add_argument("--pulse-on",  type=float, default=10.0,
                        help="On duration per pulse cycle (seconds)")
    parser.add_argument("--pulse-off", type=float, default=10.0,
                        help="Off duration per pulse cycle (seconds)")
    parser.add_argument("--cycles",    type=int,   default=5,
                        help="Number of pulse cycles")
    parser.add_argument("--ground-truth-log", type=str, default=None,
                        help="Path to write JSONL ground truth log")
    args = parser.parse_args()

    if not 0.0 < args.intensity <= 1.0:
        parser.error("--intensity must be in (0.0, 1.0]")

    gt_logger = GroundTruthLogger(args.ground_truth_log)

    def _shutdown(sig, frame):
        print("\nShutting down injector...")
        gt_logger.log(args.resource, 0.0, "stop")
        gt_logger.close()
        sys.exit(0)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    print(f"Injecting {args.resource} interference at intensity={args.intensity:.2f} "
          f"mode={args.mode}")
    print(f"PID: {os.getpid()}")

    if args.mode == "continuous":
        run_continuous(args.resource, args.intensity, args.duration, gt_logger)
    else:
        run_pulsed(args.resource, args.intensity, args.pulse_on, args.pulse_off,
                   args.cycles, gt_logger)

    gt_logger.close()
    print("Done.")


if __name__ == "__main__":
    main()
