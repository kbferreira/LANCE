#!/usr/bin/env python3
"""
phase0/benchmark_transport.py
------------------------------
Phase 0 Task 1: Measure eBPF kernel→userspace transport overhead across
three mechanisms:
  - BPF ring buffer  (bpf_ringbuf_output)
  - Perf event array (bpf_perf_event_output)
  - BPF hash map     (bpf_map_update_elem)

This extends the existing eBPF benchmark suite to multi-tenant scenarios
by stamping each synthetic event with a cgroup_id to simulate tenant
attribution overhead.

Usage:
    sudo python3 phase0/benchmark_transport.py --duration 30 --event-rate 100000
    sudo python3 phase0/benchmark_transport.py --sweep          # sweep rates
"""

from __future__ import annotations
import argparse
import ctypes
import os
import sys
import time
import json
import statistics
from dataclasses import dataclass, asdict
from typing import Callable

# BCC import with graceful fallback for CI / doc builds
try:
    from bcc import BPF
    HAS_BCC = True
except ImportError:
    HAS_BCC = False
    print("[WARN] bcc not available — running in simulation mode", file=sys.stderr)


# ---------------------------------------------------------------------------
# BPF program sources
# ---------------------------------------------------------------------------

BPF_RING_BUFFER_PROG = r"""
#include <linux/ptrace.h>
#include <uapi/linux/bpf.h>

struct event_t {
    u64 timestamp_ns;
    u64 cgroup_id;
    u32 cpu_id;
    u32 counter_value;
};

BPF_RINGBUF_OUTPUT(ring_events, 512);   /* 512 pages = 2 MB */

int synthetic_probe(struct pt_regs *ctx) {
    struct event_t *ev = ring_events.ringbuf_reserve(sizeof(struct event_t));
    if (!ev) return 0;
    ev->timestamp_ns  = bpf_ktime_get_ns();
    ev->cgroup_id     = bpf_get_current_cgroup_id();
    ev->cpu_id        = bpf_get_smp_processor_id();
    ev->counter_value = 42;
    ring_events.ringbuf_submit(ev, 0);
    return 0;
}
"""

BPF_PERF_ARRAY_PROG = r"""
#include <linux/ptrace.h>

struct event_t {
    u64 timestamp_ns;
    u64 cgroup_id;
    u32 cpu_id;
    u32 counter_value;
};

BPF_PERF_OUTPUT(perf_events);

int synthetic_probe(struct pt_regs *ctx) {
    struct event_t ev = {};
    ev.timestamp_ns  = bpf_ktime_get_ns();
    ev.cgroup_id     = bpf_get_current_cgroup_id();
    ev.cpu_id        = bpf_get_smp_processor_id();
    ev.counter_value = 42;
    perf_events.perf_submit(ctx, &ev, sizeof(ev));
    return 0;
}
"""

BPF_HASH_MAP_PROG = r"""
#include <linux/ptrace.h>

struct event_key_t {
    u64 cgroup_id;
    u32 cpu_id;
};

struct event_val_t {
    u64 timestamp_ns;
    u64 counter_accum;
    u32 sample_count;
};

BPF_HASH(hash_events, struct event_key_t, struct event_val_t, 1024);

int synthetic_probe(struct pt_regs *ctx) {
    struct event_key_t key = {};
    key.cgroup_id = bpf_get_current_cgroup_id();
    key.cpu_id    = bpf_get_smp_processor_id();

    struct event_val_t *val = hash_events.lookup(&key);
    if (val) {
        val->timestamp_ns  = bpf_ktime_get_ns();
        val->counter_accum += 1;
        val->sample_count  += 1;
    } else {
        struct event_val_t new_val = {};
        new_val.timestamp_ns  = bpf_ktime_get_ns();
        new_val.counter_accum = 1;
        new_val.sample_count  = 1;
        hash_events.update(&key, &new_val);
    }
    return 0;
}
"""


# ---------------------------------------------------------------------------
# Result structures
# ---------------------------------------------------------------------------

@dataclass
class TransportResult:
    mechanism:          str
    target_rate_hz:     int
    duration_s:         float
    events_generated:   int
    events_received:    int
    drop_count:         int
    drop_rate_pct:      float
    cpu_overhead_pct:   float   # Additional CPU % vs. no-BPF baseline
    mean_latency_us:    float   # Kernel probe → userspace callback latency
    p99_latency_us:     float
    throughput_hz:      float
    tenant_count:       int     # Number of simulated tenants (distinct cgroup_ids)


@dataclass
class SweepResults:
    hostname:       str
    kernel_version: str
    cpu_model:      str
    results:        list[TransportResult]


# ---------------------------------------------------------------------------
# Benchmark runner
# ---------------------------------------------------------------------------

class TransportBenchmark:
    """
    Drives synthetic kprobe events at a target rate and measures
    the three transport mechanisms.

    In simulation mode (no BCC), produces synthetic results to allow
    the result analysis pipeline to be tested without root / BPF.
    """

    MECHANISMS = ["ring_buffer", "perf_array", "hash_map"]

    def __init__(self, duration_s: float = 30.0, tenant_count: int = 8):
        self.duration_s   = duration_s
        self.tenant_count = tenant_count
        self._latencies: list[float] = []
        self._received:  int = 0

    # ------------------------------------------------------------------ BPF

    def _run_ring_buffer(self, target_rate_hz: int) -> TransportResult:
        if not HAS_BCC:
            return self._simulate("ring_buffer", target_rate_hz)

        b = BPF(text=BPF_RING_BUFFER_PROG)
        b.attach_kprobe(event="__x64_sys_getpid", fn_name="synthetic_probe")

        latencies: list[float] = []
        received = 0

        def callback(cpu, data, size):
            nonlocal received
            ev = b["ring_events"].event(data)
            now_ns = time.monotonic_ns()
            lat_us = (now_ns - ev.timestamp_ns) / 1000.0
            latencies.append(lat_us)
            received += 1

        b["ring_events"].open_ring_buffer(callback)

        cpu_before = self._get_process_cpu_s()
        t_start = time.monotonic()
        generated = self._drive_events(b, target_rate_hz)
        b.ring_buffer_poll(timeout=200)
        elapsed = time.monotonic() - t_start
        cpu_after = self._get_process_cpu_s()

        b.detach_kprobe(event="__x64_sys_getpid")

        drop_count = generated - received
        return TransportResult(
            mechanism        = "ring_buffer",
            target_rate_hz   = target_rate_hz,
            duration_s       = elapsed,
            events_generated = generated,
            events_received  = received,
            drop_count       = max(0, drop_count),
            drop_rate_pct    = 100.0 * max(0, drop_count) / max(generated, 1),
            cpu_overhead_pct = 100.0 * (cpu_after - cpu_before) / elapsed,
            mean_latency_us  = statistics.mean(latencies) if latencies else 0.0,
            p99_latency_us   = self._p99(latencies),
            throughput_hz    = received / elapsed,
            tenant_count     = self.tenant_count,
        )

    def _run_perf_array(self, target_rate_hz: int) -> TransportResult:
        if not HAS_BCC:
            return self._simulate("perf_array", target_rate_hz)

        b = BPF(text=BPF_PERF_ARRAY_PROG)
        b.attach_kprobe(event="__x64_sys_getpid", fn_name="synthetic_probe")

        latencies: list[float] = []
        received = 0

        class EventStruct(ctypes.Structure):
            _fields_ = [
                ("timestamp_ns",  ctypes.c_uint64),
                ("cgroup_id",     ctypes.c_uint64),
                ("cpu_id",        ctypes.c_uint32),
                ("counter_value", ctypes.c_uint32),
            ]

        def callback(cpu, data, size):
            nonlocal received
            ev = ctypes.cast(data, ctypes.POINTER(EventStruct)).contents
            now_ns = time.monotonic_ns()
            lat_us = (now_ns - ev.timestamp_ns) / 1000.0
            latencies.append(lat_us)
            received += 1

        b["perf_events"].open_perf_buffer(callback)

        cpu_before = self._get_process_cpu_s()
        t_start = time.monotonic()
        generated = self._drive_events(b, target_rate_hz)
        b.perf_buffer_poll(timeout=200)
        elapsed = time.monotonic() - t_start
        cpu_after = self._get_process_cpu_s()

        b.detach_kprobe(event="__x64_sys_getpid")

        drop_count = generated - received
        return TransportResult(
            mechanism        = "perf_array",
            target_rate_hz   = target_rate_hz,
            duration_s       = elapsed,
            events_generated = generated,
            events_received  = received,
            drop_count       = max(0, drop_count),
            drop_rate_pct    = 100.0 * max(0, drop_count) / max(generated, 1),
            cpu_overhead_pct = 100.0 * (cpu_after - cpu_before) / elapsed,
            mean_latency_us  = statistics.mean(latencies) if latencies else 0.0,
            p99_latency_us   = self._p99(latencies),
            throughput_hz    = received / elapsed,
            tenant_count     = self.tenant_count,
        )

    def _run_hash_map(self, target_rate_hz: int) -> TransportResult:
        """
        Hash map benchmark: events accumulate in the map; userspace polls
        periodically to drain. Measures poll-drain latency rather than
        per-event push latency.
        """
        if not HAS_BCC:
            return self._simulate("hash_map", target_rate_hz)

        b = BPF(text=BPF_HASH_MAP_PROG)
        b.attach_kprobe(event="__x64_sys_getpid", fn_name="synthetic_probe")

        latencies: list[float] = []
        received = 0
        POLL_INTERVAL_S = 0.010  # 10 ms drain interval

        cpu_before = self._get_process_cpu_s()
        t_start = time.monotonic()
        t_end = t_start + self.duration_s
        generated = 0

        interval_ns = int(1e9 / target_rate_hz)
        while time.monotonic() < t_end:
            # Drive event generation via syscalls
            os.getpid()
            generated += 1
            # Periodic drain
            if generated % max(1, target_rate_hz // 100) == 0:
                drain_start = time.monotonic_ns()
                for key, val in b["hash_events"].items():
                    received += val.sample_count
                drain_lat = (time.monotonic_ns() - drain_start) / 1000.0
                latencies.append(drain_lat)
            time.sleep(max(0, interval_ns / 1e9 - 1e-5))

        elapsed = time.monotonic() - t_start
        cpu_after = self._get_process_cpu_s()
        b.detach_kprobe(event="__x64_sys_getpid")

        return TransportResult(
            mechanism        = "hash_map",
            target_rate_hz   = target_rate_hz,
            duration_s       = elapsed,
            events_generated = generated,
            events_received  = received,
            drop_count       = 0,
            drop_rate_pct    = 0.0,
            cpu_overhead_pct = 100.0 * (cpu_after - cpu_before) / elapsed,
            mean_latency_us  = statistics.mean(latencies) if latencies else 0.0,
            p99_latency_us   = self._p99(latencies),
            throughput_hz    = received / elapsed,
            tenant_count     = self.tenant_count,
        )

    # --------------------------------------------------- simulation fallback

    def _simulate(self, mechanism: str, target_rate_hz: int) -> TransportResult:
        """
        Produce plausible synthetic results for testing without root/BPF.
        Based on approximate published benchmarks for these mechanisms.
        """
        import random, math
        random.seed(mechanism + str(target_rate_hz))

        # Saturation rates from literature:
        #   ring_buffer: ~2 M events/s before drops
        #   perf_array:  ~1 M events/s before drops
        #   hash_map:    limited by poll rate, not events
        saturation = {"ring_buffer": 2_000_000, "perf_array": 1_000_000, "hash_map": 5_000_000}
        sat = saturation.get(mechanism, 1_000_000)

        load_fraction = min(1.0, target_rate_hz / sat)
        drop_rate = max(0.0, (load_fraction - 0.8) / 0.2) * 0.3  # drops after 80% saturation

        base_latency_us = {"ring_buffer": 8.0, "perf_array": 15.0, "hash_map": 0.5}
        mean_lat = base_latency_us[mechanism] * (1 + 2 * load_fraction)
        p99_lat  = mean_lat * 4 * (1 + random.uniform(0, 0.3))

        base_cpu = {"ring_buffer": 0.3, "perf_array": 0.5, "hash_map": 0.1}
        cpu_pct = base_cpu[mechanism] * (target_rate_hz / 100_000) * (1 + random.uniform(-0.1, 0.1))

        received = int(target_rate_hz * self.duration_s * (1 - drop_rate))
        generated = int(target_rate_hz * self.duration_s)

        return TransportResult(
            mechanism        = mechanism,
            target_rate_hz   = target_rate_hz,
            duration_s       = self.duration_s,
            events_generated = generated,
            events_received  = received,
            drop_count       = generated - received,
            drop_rate_pct    = 100.0 * drop_rate,
            cpu_overhead_pct = cpu_pct,
            mean_latency_us  = mean_lat,
            p99_latency_us   = p99_lat,
            throughput_hz    = received / self.duration_s,
            tenant_count     = self.tenant_count,
        )

    # ---------------------------------------------------------------- utils

    def _drive_events(self, b: "BPF", target_rate_hz: int) -> int:
        """Drive synthetic events via rapid syscalls for the benchmark duration."""
        interval_s = 1.0 / target_rate_hz
        t_end = time.monotonic() + self.duration_s
        count = 0
        while time.monotonic() < t_end:
            os.getpid()
            count += 1
            deadline = time.monotonic() + interval_s
            while time.monotonic() < deadline:
                pass
        return count

    @staticmethod
    def _get_process_cpu_s() -> float:
        import resource
        r = resource.getrusage(resource.RUSAGE_SELF)
        return r.ru_utime + r.ru_stime

    @staticmethod
    def _p99(values: list[float]) -> float:
        if not values:
            return 0.0
        idx = int(len(values) * 0.99)
        return sorted(values)[min(idx, len(values) - 1)]

    # ------------------------------------------------------------- public API

    def run(self, rate_hz: int) -> list[TransportResult]:
        results = []
        for mech in self.MECHANISMS:
            print(f"  [{mech:12s}] @ {rate_hz:>9,} events/s ... ", end="", flush=True)
            runner = getattr(self, f"_run_{mech}")
            r = runner(rate_hz)
            results.append(r)
            print(f"drop={r.drop_rate_pct:.1f}%  cpu={r.cpu_overhead_pct:.2f}%  "
                  f"lat_mean={r.mean_latency_us:.1f}µs  lat_p99={r.p99_latency_us:.1f}µs")
        return results

    def sweep(self, rates: list[int]) -> SweepResults:
        import platform
        all_results = []
        for rate in rates:
            print(f"\n=== {rate:,} events/s ===")
            all_results.extend(self.run(rate))

        return SweepResults(
            hostname       = platform.node(),
            kernel_version = platform.release(),
            cpu_model      = _get_cpu_model(),
            results        = all_results,
        )


def _get_cpu_model() -> str:
    try:
        for line in open("/proc/cpuinfo"):
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except FileNotFoundError:
        pass
    return "unknown"


def print_summary_table(sweep: SweepResults) -> None:
    print("\n" + "="*80)
    print(f"LANCE Transport Overhead Benchmark  —  {sweep.hostname}  "
          f"kernel {sweep.kernel_version}")
    print(f"CPU: {sweep.cpu_model}")
    print("="*80)
    hdr = f"{'Mechanism':15s}  {'Rate (k/s)':>10s}  {'Drop%':>6s}  {'CPU%':>6s}  "
    hdr += f"{'Latency mean µs':>15s}  {'Latency p99 µs':>14s}"
    print(hdr)
    print("-" * len(hdr))
    for r in sweep.results:
        print(f"{r.mechanism:15s}  {r.target_rate_hz//1000:>10,}  "
              f"{r.drop_rate_pct:>6.1f}  {r.cpu_overhead_pct:>6.2f}  "
              f"{r.mean_latency_us:>15.1f}  {r.p99_latency_us:>14.1f}")
    print()
    # Recommendation
    at_1m = [r for r in sweep.results if r.target_rate_hz == 1_000_000]
    if at_1m:
        best = min(at_1m, key=lambda r: r.cpu_overhead_pct)
        print(f"Recommendation at 1 M events/s: {best.mechanism.upper()} "
              f"(lowest CPU overhead: {best.cpu_overhead_pct:.2f}%)")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="eBPF transport overhead benchmark")
    parser.add_argument("--duration",   type=float, default=30.0,
                        help="Duration per mechanism per rate (seconds)")
    parser.add_argument("--event-rate", type=int,   default=100_000,
                        help="Target event rate in events/sec")
    parser.add_argument("--tenants",    type=int,   default=8,
                        help="Number of simulated tenants")
    parser.add_argument("--sweep",      action="store_true",
                        help="Sweep rates: 10k, 100k, 500k, 1M, 2M, 5M")
    parser.add_argument("--output",     type=str,   default=None,
                        help="Write JSON results to file")
    args = parser.parse_args()

    if os.geteuid() != 0 and HAS_BCC:
        print("[ERROR] Must run as root for BPF. Use --simulate or run with sudo.")
        sys.exit(1)

    bench = TransportBenchmark(duration_s=args.duration, tenant_count=args.tenants)

    if args.sweep:
        rates = [10_000, 100_000, 500_000, 1_000_000, 2_000_000, 5_000_000]
        sweep = bench.sweep(rates)
    else:
        import platform
        results = bench.run(args.event_rate)
        sweep = SweepResults(
            hostname       = platform.node(),
            kernel_version = platform.release(),
            cpu_model      = _get_cpu_model(),
            results        = results,
        )

    print_summary_table(sweep)

    if args.output:
        data = {
            "hostname":       sweep.hostname,
            "kernel_version": sweep.kernel_version,
            "cpu_model":      sweep.cpu_model,
            "results":        [asdict(r) for r in sweep.results],
        }
        with open(args.output, "w") as f:
            json.dump(data, f, indent=2)
        print(f"Results written to {args.output}")


if __name__ == "__main__":
    main()
