#!/usr/bin/env python3
"""
phase0/gap_analysis.py
-----------------------
Phase 0 Task 3: Counter coverage gap analyzer.

Produces the interference taxonomy from the research plan:
  resource_type × workload_class × measurable_signal × existing_tool_coverage

Outputs:
  - Gap analysis table (terminal + JSON)
  - Recommendation for Phase 1 counter set priority
  - System capability report (what PMU events are actually available)

Key acronyms: PMU (Performance Monitoring Unit), LLC (Last-Level Cache),
  CAT (Cache Allocation Technology), MBA (Memory Bandwidth Allocation),
  CMT (Cache Monitoring Technology), NUMA (Non-Uniform Memory Access),
  HCA (Host Channel Adapter / InfiniBand NIC).

Usage:
    python3 phase0/gap_analysis.py
    python3 phase0/gap_analysis.py --output gap_analysis.json
"""

from __future__ import annotations
import argparse
import json
import os
import subprocess
import sys
from dataclasses import dataclass, asdict, field
from pathlib import Path
from typing import Optional


# ---------------------------------------------------------------------------
# Taxonomy data structures
# ---------------------------------------------------------------------------

@dataclass
class CoverageEntry:
    resource:        str
    workload_class:  str
    signal:          str            # Observable counter or metric
    existing_tool:   str            # What tool currently provides this
    coverage:        str            # "full" | "partial" | "none"
    gap_description: str
    priority:        str            # "critical" | "high" | "medium" | "low"
    phase1_counter:  Optional[str]  # Proposed eBPF counter to fill the gap


# Taxonomy entries — derived from literature review and prior work gaps
TAXONOMY: list[CoverageEntry] = [

    # ── LLC ──────────────────────────────────────────────────────────────────
    CoverageEntry(
        resource        = "LLC",
        workload_class  = "MPI_COMPUTE",
        signal          = "LLC_MISSES per cgroup",
        existing_tool   = "perf stat (per-job, opt-in)",
        coverage        = "partial",
        gap_description = "perf stat is per-job, not continuous; cannot attribute to co-tenant",
        priority        = "critical",
        phase1_counter  = "PERF_COUNT_HW_CACHE_MISSES with cgroup_id tag",
    ),
    CoverageEntry(
        resource        = "LLC",
        workload_class  = "ML_TRAINING",
        signal          = "LLC occupancy per tenant",
        existing_tool   = "Intel CMT (Cache Monitoring Tech)",
        coverage        = "partial",
        gap_description = "CMT requires CLOS assignment; does not correlate with victim IPC in real time",
        priority        = "high",
        phase1_counter  = "Intel CMT + eBPF correlation bridge",
    ),
    CoverageEntry(
        resource        = "LLC",
        workload_class  = "IO_SEQUENTIAL",
        signal          = "LLC eviction rate",
        existing_tool   = "none",
        coverage        = "none",
        gap_description = "No tool provides per-tenant LLC eviction rate; I/O buffers evict silently",
        priority        = "high",
        phase1_counter  = "LLC_MISSES + MEM_LOAD_RETIRED.L3_MISS delta",
    ),

    # ── Memory Bandwidth ──────────────────────────────────────────────────────
    CoverageEntry(
        resource        = "MEMORY_BW",
        workload_class  = "MPI_ALLREDUCE",
        signal          = "DRAM BW per tenant (GB/s)",
        existing_tool   = "Intel MBA (Memory Bandwidth Allocation) — allocation only",
        coverage        = "partial",
        gap_description = "MBA can limit BW but cannot measure per-tenant consumption in real time",
        priority        = "critical",
        phase1_counter  = "OFFCORE_REQUESTS_OUTSTANDING.ALL_DATA_RD + eBPF cgroup tag",
    ),
    CoverageEntry(
        resource        = "MEMORY_BW",
        workload_class  = "IO_RANDOM",
        signal          = "Memory controller request queue depth",
        existing_tool   = "none",
        coverage        = "none",
        gap_description = "Random I/O creates bursty memory pressure invisible to BW counters",
        priority        = "medium",
        phase1_counter  = "UNC_M_CAS_COUNT (uncore IMC PMU)",
    ),

    # ── NUMA ──────────────────────────────────────────────────────────────────
    CoverageEntry(
        resource        = "NUMA_REMOTE",
        workload_class  = "MPI_COMPUTE",
        signal          = "Remote NUMA access fraction per tenant",
        existing_tool   = "numastat (system-wide, not per-tenant)",
        coverage        = "partial",
        gap_description = "numastat shows totals; cannot attribute remote accesses to specific tenant",
        priority        = "high",
        phase1_counter  = "MEM_LOAD_RETIRED.REMOTE_PMM + NUMA_HIT via perf_event cgroup",
    ),
    CoverageEntry(
        resource        = "NUMA_REMOTE",
        workload_class  = "ML_TRAINING",
        signal          = "NUMA migration rate",
        existing_tool   = "perf stat numa_migrations tracepoint",
        coverage        = "partial",
        gap_description = "Migration tracepoint available but not attributed to co-tenant cause",
        priority        = "medium",
        phase1_counter  = "tracepoint:migrate:mm_migrate_pages with cgroup_id",
    ),

    # ── PCIe ──────────────────────────────────────────────────────────────────
    CoverageEntry(
        resource        = "PCIE",
        workload_class  = "ML_TRAINING",
        signal          = "PCIe DMA transaction rate per tenant",
        existing_tool   = "DCGM (GPU-level, not per-tenant on shared GPU)",
        coverage        = "partial",
        gap_description = "DCGM shows GPU-side metrics; PCIe contention between tenants not visible",
        priority        = "high",
        phase1_counter  = "UNC_IIO_TXN_REQ_OF_CPU (uncore IIO PMU)",
    ),
    CoverageEntry(
        resource        = "PCIE",
        workload_class  = "IO_SEQUENTIAL",
        signal          = "NVMe/storage DMA bandwidth",
        existing_tool   = "iostat (device-level)",
        coverage        = "partial",
        gap_description = "iostat is per-device; cannot distinguish tenant DMA from OS buffer cache",
        priority        = "medium",
        phase1_counter  = "kprobe:nvme_queue_rq + DMA size extraction",
    ),

    # ── Interconnect ──────────────────────────────────────────────────────────
    CoverageEntry(
        resource        = "INTERCONNECT",
        workload_class  = "MPI_ALLREDUCE",
        signal          = "HCA send credit stalls per job",
        existing_tool   = "ibstat / perfquery (port-level only)",
        coverage        = "partial",
        gap_description = "InfiniBand counters are per-port; cannot map stalls to tenant job",
        priority        = "high",
        phase1_counter  = "HCA PCIe MMIO read + job-to-port placement map join",
    ),
    CoverageEntry(
        resource        = "INTERCONNECT",
        workload_class  = "MPI_ALLREDUCE",
        signal          = "Adaptive routing path changes during collectives",
        existing_tool   = "none",
        coverage        = "none",
        gap_description = "No tool correlates adaptive routing transitions with per-tenant latency spikes",
        priority        = "medium",
        phase1_counter  = "HCA port counters + timestamp-aligned correlation (Phase 3)",
    ),

    # ── Compute (IPC — victim signal) ─────────────────────────────────────────
    CoverageEntry(
        resource        = "COMPUTE_IPC",
        workload_class  = "ALL",
        signal          = "IPC per tenant (victim degradation signal)",
        existing_tool   = "perf stat (per-job, opt-in)",
        coverage        = "partial",
        gap_description = "IPC is the primary victim signal but requires continuous per-cgroup measurement; "
                          "perf stat is job-scoped and not multi-tenant",
        priority        = "critical",
        phase1_counter  = "INST_RETIRED + CPU_CLK_UNHALTED via perf_event_open per cgroup",
    ),
]


# ---------------------------------------------------------------------------
# System capability probe
# ---------------------------------------------------------------------------

@dataclass
class SystemCapabilities:
    kernel_version:         str
    perf_paranoia:          int
    has_bpf:                bool
    has_resctrl:            bool
    has_resctrl_cat:        bool
    has_resctrl_mba:        bool
    has_cmt:                bool    # Intel Cache Monitoring Tech
    has_intel_iio_pmu:      bool    # Uncore IIO (PCIe) PMU
    has_imc_pmu:            bool    # Uncore IMC (memory controller) PMU
    numa_nodes:             int
    available_pmu_events:   list[str] = field(default_factory=list)
    missing_pmu_events:     list[str] = field(default_factory=list)


REQUIRED_PMU_EVENTS = [
    "cpu/cache-misses/",
    "cpu/cache-references/",
    "cpu/instructions/",
    "cpu/cycles/",
    "cpu/mem-loads/",
    "cpu/mem-stores/",
]


def probe_system() -> SystemCapabilities:
    kernel = "unknown"
    try:
        kernel = Path("/proc/version").read_text().split()[2]
    except (FileNotFoundError, IndexError):
        pass

    try:
        paranoia = int(Path("/proc/sys/kernel/perf_event_paranoid").read_text().strip())
    except (FileNotFoundError, ValueError):
        paranoia = 3

    has_bpf         = Path("/sys/kernel/btf/vmlinux").exists()
    has_resctrl     = Path("/sys/fs/resctrl").exists()
    has_resctrl_cat = Path("/sys/fs/resctrl/info/L3").exists()
    has_resctrl_mba = Path("/sys/fs/resctrl/info/MB").exists()
    has_cmt         = Path("/sys/fs/resctrl/info/L3_MON").exists()

    # Check uncore PMUs
    pmu_base = Path("/sys/bus/event_source/devices")
    has_intel_iio_pmu = any(pmu_base.glob("uncore_iio*")) if pmu_base.exists() else False
    has_imc_pmu       = any(pmu_base.glob("uncore_imc*")) if pmu_base.exists() else False

    # Count NUMA nodes
    numa_nodes = len(list(Path("/sys/devices/system/node").glob("node*"))) if \
        Path("/sys/devices/system/node").exists() else 1

    # Check available perf events
    available, missing = [], []
    for ev in REQUIRED_PMU_EVENTS:
        result = subprocess.run(
            ["perf", "stat", "-e", ev, "--", "true"],
            capture_output=True, text=True
        )
        if result.returncode == 0 and "<not supported>" not in result.stderr:
            available.append(ev)
        else:
            missing.append(ev)

    return SystemCapabilities(
        kernel_version       = kernel,
        perf_paranoia        = paranoia,
        has_bpf              = has_bpf,
        has_resctrl          = has_resctrl,
        has_resctrl_cat      = has_resctrl_cat,
        has_resctrl_mba      = has_resctrl_mba,
        has_cmt              = has_cmt,
        has_intel_iio_pmu    = has_intel_iio_pmu,
        has_imc_pmu          = has_imc_pmu,
        numa_nodes           = numa_nodes,
        available_pmu_events = available,
        missing_pmu_events   = missing,
    )


# ---------------------------------------------------------------------------
# Priority scoring and recommendation
# ---------------------------------------------------------------------------

PRIORITY_ORDER = {"critical": 0, "high": 1, "medium": 2, "low": 3}
COVERAGE_SCORE = {"none": 2, "partial": 1, "full": 0}


def prioritized_entries() -> list[CoverageEntry]:
    return sorted(
        TAXONOMY,
        key=lambda e: (PRIORITY_ORDER[e.priority], COVERAGE_SCORE.get(e.coverage, 0))
    )


def phase1_counter_set(cap: SystemCapabilities) -> list[str]:
    """
    Return the recommended Phase 1 counter set, adjusted for what
    the system actually supports.
    """
    counters = []
    for entry in prioritized_entries():
        if entry.coverage in ("none", "partial") and entry.phase1_counter:
            # Filter out uncore PMUs if not available
            if "IIO" in entry.phase1_counter and not cap.has_intel_iio_pmu:
                continue
            if "IMC" in entry.phase1_counter and not cap.has_imc_pmu:
                continue
            if entry.phase1_counter not in counters:
                counters.append(entry.phase1_counter)
    return counters


# ---------------------------------------------------------------------------
# Output formatting
# ---------------------------------------------------------------------------

COVERAGE_COLOR = {"full": "\033[32m", "partial": "\033[33m", "none": "\033[31m"}
PRIORITY_COLOR = {"critical": "\033[91m", "high": "\033[93m", "medium": "\033[94m", "low": "\033[37m"}
RESET = "\033[0m"


def print_taxonomy_table(use_color: bool = True) -> None:
    entries = prioritized_entries()
    col_w = [12, 14, 30, 7, 9, 36]
    headers = ["Resource", "Workload", "Signal", "Coverage", "Priority", "Gap description"]
    sep = "+" + "+".join("-" * (w + 2) for w in col_w) + "+"

    print("\n" + sep)
    hdr = "| " + " | ".join(h.ljust(w) for h, w in zip(headers, col_w)) + " |"
    print(hdr)
    print(sep)

    for e in entries:
        cov_str = e.coverage
        pri_str = e.priority
        if use_color and sys.stdout.isatty():
            cov_str = COVERAGE_COLOR.get(e.coverage, "") + e.coverage.ljust(col_w[3]) + RESET
            pri_str = PRIORITY_COLOR.get(e.priority, "") + e.priority.ljust(col_w[4]) + RESET

        row = (f"| {e.resource[:col_w[0]].ljust(col_w[0])} "
               f"| {e.workload_class[:col_w[1]].ljust(col_w[1])} "
               f"| {e.signal[:col_w[2]].ljust(col_w[2])} "
               f"| {cov_str:<{col_w[3]}} "
               f"| {pri_str:<{col_w[4]}} "
               f"| {e.gap_description[:col_w[5]].ljust(col_w[5])} |")
        print(row)
    print(sep)


def print_capability_report(cap: SystemCapabilities) -> None:
    print("\n── System Capability Report ──────────────────────────────────────────")
    print(f"  Kernel:        {cap.kernel_version}")
    print(f"  perf paranoia: {cap.perf_paranoia}  "
          f"({'OK' if cap.perf_paranoia <= 1 else 'need <=1 for kernel events'})")
    print(f"  BPF/CO-RE:     {'YES' if cap.has_bpf else 'NO'}")
    print(f"  resctrl:       {'YES' if cap.has_resctrl else 'NO'}")
    print(f"    ├─ CAT:      {'YES' if cap.has_resctrl_cat else 'NO'}")
    print(f"    ├─ MBA:      {'YES' if cap.has_resctrl_mba else 'NO'}")
    print(f"    └─ CMT:      {'YES' if cap.has_cmt else 'NO'}")
    print(f"  Uncore IIO:    {'YES' if cap.has_intel_iio_pmu else 'NO'} (PCIe monitoring)")
    print(f"  Uncore IMC:    {'YES' if cap.has_imc_pmu else 'NO'} (memory controller)")
    print(f"  NUMA nodes:    {cap.numa_nodes}")
    if cap.missing_pmu_events:
        print(f"  Missing PMU:   {', '.join(cap.missing_pmu_events)}")


def print_phase1_recommendations(counters: list[str]) -> None:
    print("\n── Phase 1 Counter Set Recommendation ───────────────────────────────")
    for i, c in enumerate(counters, 1):
        print(f"  {i:2d}. {c}")
    print()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="LANCE — counter coverage gap analysis"
    )
    parser.add_argument("--output",    type=str,            help="Write JSON report to file")
    parser.add_argument("--no-probe",  action="store_true", help="Skip live system capability probe")
    args = parser.parse_args()

    print("LANCE — Coverage Gap Analysis")
    print("=" * 60)

    print_taxonomy_table()

    if args.no_probe:
        cap = SystemCapabilities(
            kernel_version="(not probed)", perf_paranoia=-1,
            has_bpf=False, has_resctrl=False, has_resctrl_cat=False,
            has_resctrl_mba=False, has_cmt=False,
            has_intel_iio_pmu=False, has_imc_pmu=False, numa_nodes=1
        )
    else:
        print("\nProbing system capabilities...")
        cap = probe_system()
        print_capability_report(cap)

    counters = phase1_counter_set(cap)
    print_phase1_recommendations(counters)

    # Gap summary
    none_count    = sum(1 for e in TAXONOMY if e.coverage == "none")
    partial_count = sum(1 for e in TAXONOMY if e.coverage == "partial")
    full_count    = sum(1 for e in TAXONOMY if e.coverage == "full")
    critical_gaps = sum(1 for e in TAXONOMY if e.coverage != "full" and e.priority == "critical")

    print(f"Summary: {none_count} gaps uncovered, {partial_count} partially covered, "
          f"{full_count} fully covered")
    print(f"Critical gaps requiring Phase 1 instrumentation: {critical_gaps}")

    if args.output:
        data = {
            "taxonomy":        [asdict(e) for e in TAXONOMY],
            "capabilities":    asdict(cap),
            "phase1_counters": counters,
            "summary": {
                "none_count":    none_count,
                "partial_count": partial_count,
                "full_count":    full_count,
                "critical_gaps": critical_gaps,
            }
        }
        with open(args.output, "w") as f:
            json.dump(data, f, indent=2)
        print(f"Report written to {args.output}")


if __name__ == "__main__":
    main()
