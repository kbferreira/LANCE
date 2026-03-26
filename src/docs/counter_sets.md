# LANCE — PMU Counter Reference


Counter sets used by the Phase 1 collector, organized by resource type.
Derived from Phase 0 gap analysis (`phase0/gap_analysis.py`).

**Acronyms used in this document:**
PMU (Performance Monitoring Unit), IPC (Instructions Per Cycle),
LLC (Last-Level Cache), PEBS (Precise Event-Based Sampling — Intel),
IBS (Instruction-Based Sampling — AMD), DRAM (Dynamic Random-Access Memory),
DMA (Direct Memory Access), IIO (Integrated I/O — Intel uncore subsystem),
IMC (Integrated Memory Controller), CAS (Column Address Strobe — a DRAM
transaction type), CAT (Cache Allocation Technology), MBA (Memory Bandwidth
Allocation), MPI (Message Passing Interface), NUMA (Non-Uniform Memory Access),
SNR (Signal-to-Noise Ratio).

Priority levels: **critical** (always resident), **high** (Group 1), **medium** (Group 2), **low** (Group 3+).

---

## Always-Resident Counters (IPC — Victim Signal)

These two counters occupy 2 PMU slots permanently and are never rotated out.
IPC is the primary signal indicating a tenant is degraded.

| Counter name | perf event | Raw config | Period | Notes |
|---|---|---|---|---|
| `instructions` | `PERF_COUNT_HW_INSTRUCTIONS` | — | 1M | Retired instruction count |
| `cpu_cycles` | `PERF_COUNT_HW_CPU_CYCLES` | — | 1M | Unhalted core cycles |

Derived metric: `IPC = instructions / cycles`

---

## Group 1: LLC (Last-Level Cache) Contention (High Priority)

LLC misses are the most reliable signal for LLC-thrashing interference.
Miss rate (`llc_misses / llc_references`) is the aggressor attribution signal.

| Counter name | perf event | Raw config | Period | Vendor | Notes |
|---|---|---|---|---|---|
| `llc_misses` | `PERF_COUNT_HW_CACHE_MISSES` | — | 100K | All | LLC demand load misses |
| `llc_references` | `PERF_COUNT_HW_CACHE_REFERENCES` | — | 100K | All | LLC demand references (hits + misses) |

**Causal use:** High `llc_misses` in aggressor correlates with elevated miss rate in victim → LLC attribution.

---

## Group 1: Memory Bandwidth (High Priority)

Memory bandwidth exhaustion is the second most common interference source.
OFFCORE counters capture actual DRAM traffic.

| Counter name | perf event | Raw config | Period | Vendor | Notes |
|---|---|---|---|---|---|
| `mem_load_l3_miss` | — | `0x60D1` | 100K | Intel | `MEM_LOAD_RETIRED.L3_MISS` — PEBS precise |
| `offcore_demand_data_rd` | — | `0x4301B7` | 100K | Intel | `OFFCORE_REQUESTS:DEMAND_DATA_RD` |
| `amd_l3_miss` | — | `0x400000000400091` | 100K | AMD | L3 cache miss (IBS fallback) |

**Causal use:** High `mem_load_l3_miss` rate in aggressor within `max_lag_ms` of victim IPC drop → memory BW attribution.

---

## Group 2: NUMA Remote Accesses (High Priority)

NUMA remote accesses cause 2–4× latency inflation. Attribution requires identifying
which tenant's allocations are causing cross-node traffic for another tenant.

| Counter name | perf event | Raw config | Period | Vendor | Notes |
|---|---|---|---|---|---|
| `numa_remote_access` | — | `0x01D3` | 100K | Intel | `MEM_LOAD_L3_MISS_RETIRED.REMOTE_DRAM` |

**Causal use:** Spike in `numa_remote_access` for aggressor → NUMA interference in victim. Also fires `EVENT_NUMA_MIGRATION` tracepoint when pages migrate.

---

## Group 2: PCIe DMA Transactions (Medium Priority — Uncore)

PCIe contention is relevant primarily for GPU workloads sharing a PCIe switch.
Requires uncore IIO PMU (`/sys/bus/event_source/devices/uncore_iio_*`).

| Counter name | PMU | Raw config | Period | Vendor | Notes |
|---|---|---|---|---|---|
| `iio_txn_req_cpu` | `uncore_iio` | `0x83` | 10K | Intel | `UNC_IIO_TXN_REQ_OF_CPU` — CPU→PCIe |

**Causal use:** High PCIe transaction rate in aggressor → PCIe BW saturation affecting victim's GPU transfers.

---

## Group 3: Memory Controller — Uncore (Medium Priority)

Uncore IMC (integrated memory controller) counters provide ground truth DRAM bandwidth,
but are socket-wide (not per-process). Used as a corroborating signal.

| Counter name | PMU | Raw config | Period | Vendor | Notes |
|---|---|---|---|---|---|
| `imc_cas_reads` | `uncore_imc` | `0x04` | 10K | Intel | `UNC_M_CAS_COUNT.RD` |
| `imc_cas_writes` | `uncore_imc` | `0x08` | 10K | Intel | `UNC_M_CAS_COUNT.WR` |

**Derived:** `DRAM_BW_GB/s ≈ (cas_reads + cas_writes) * 64 / interval_ns * 1e9 / 1e9`

---

## Tracepoint Events (Always Active — No PMU Slot Cost)

These are kernel tracepoints attached via `tracepoint:` prefix; they do not consume
PMU counter slots and are always active regardless of multiplexing state.

| Tracepoint | Event | Attribution use |
|---|---|---|
| `migrate:mm_migrate_pages` | Pages moved between NUMA nodes | NUMA interference marker |
| `vmscan:mm_vmscan_direct_reclaim_begin` | Process stalled in direct reclaim | Memory pressure marker |
| `kprobe:sys_futex` (FUTEX_WAIT) | MPI barrier / synchronization wait | False-attribution suppression |

---

## PMU Multiplexing Schedule

With 4 hardware PMU counter slots and 2 always-resident IPC counters,
2 slots remain for rotation. Rotation interval: **10 ms** (configurable via `pmu_multiplex_interval_ms`).

```
Slot 0-1: instructions, cpu_cycles          (always resident)
Slot 2-3: [rotated on 10ms interval]

  Group 0 (50% time):  llc_misses, llc_references
  Group 1 (50% time):  mem_load_l3_miss, offcore_demand_data_rd

  Gap fraction: 50% per non-IPC counter
```

With 8 PMU slots (newer Intel/AMD):
```
Slot 0-1: instructions, cpu_cycles          (always resident)
Slot 2-7: [6 slots, Group 0 + Group 1 fit simultaneously]

  Group 0 (100% time): llc_misses, llc_references,
                        mem_load_l3_miss, offcore_demand_data_rd,
                        numa_remote_access, branch_misses

  Gap fraction: 0% (all counters resident simultaneously)
```

The `phase1/pmu_config.py` `CounterMultiplexer` auto-detects available slots
and packs groups optimally.

---

## Group 4: Interconnect — InfiniBand HCA (High Priority, Phase 3)

InfiniBand HCA (Host Channel Adapter) counters are collected by `phase3/fabric_collector.py`
via the kernel sysfs interface at `/sys/class/infiniband/<hca>/ports/<port>/counters/`.
Unlike compute-side PMU counters, these are read-polled (not event-driven) at a
configurable interval (default 500 ms).

| Counter name | Sysfs path | Attribution signal |
|---|---|---|
| `port_xmit_wait` | `counters/port_xmit_wait` | **Send credit stall cycles** — primary interconnect attribution signal. High values mean the sender is blocked waiting for flow-control credits from the switch, indicating fabric congestion. |
| `port_xmit_data` | `counters/port_xmit_data` | Bytes transmitted (× 4 bytes per IB data unit). Used to compute per-tenant transmit bandwidth. |
| `port_rcv_data` | `counters/port_rcv_data` | Bytes received. Used to compute per-tenant receive bandwidth. |
| `port_xmit_discards` | `counters/port_xmit_discards` | Discarded transmit packets — proxy for send queue depth under congestion. |
| `port_rcv_errors` | `counters/port_rcv_errors` | Receive errors — indicates signal integrity or switch congestion issues. |

**Causal use:** Elevated `port_xmit_wait` on a tenant's allocated HCA ports, correlated
with victim IPC degradation during MPI collective operations, indicates interconnect
bandwidth saturation causing collective stalls.

**Tenant attribution:** HCA counters are per-port, not per-process. Tenant attribution
requires a placement map (`/var/run/lance/tenant_port_map.json`) populated by the
workload manager (Slurm/PBS), which records which jobs are allocated to which HCA
virtual lanes or partition keys.

**Availability:** All InfiniBand HCAs (Mellanox/NVIDIA ConnectX-4 and later,
Intel Omni-Path). Not applicable to Ethernet-only clusters (use RDMA over Converged
Ethernet counters instead via `rdma` sysfs).

---

## Intel vs AMD Counter Availability

| Resource | Intel Ice Lake+ | Intel Skylake | AMD Milan+ | AMD Rome |
|---|---|---|---|---|
| LLC misses (per-process) | ✅ HW event | ✅ HW event | ✅ HW event | ✅ HW event |
| Mem BW (OFFCORE) | ✅ raw 0x60D1 | ✅ raw 0x60D1 | ⚠ IBS only | ⚠ IBS only |
| NUMA remote | ✅ raw 0x01D3 | ✅ | ❌ (use IBS) | ❌ |
| PCIe (uncore IIO) | ✅ | ✅ | ❌ | ❌ |
| IMC CAS (uncore) | ✅ | ✅ | ✅ (DF PMU) | ✅ |
| InfiniBand HCA | ✅ sysfs poll | ✅ sysfs poll | ✅ sysfs poll | ✅ sysfs poll |
| CAT enforcement | ✅ | ✅ | ✅ (QoS) | ✅ |
| MBA enforcement | ✅ Ice Lake+ | ❌ | ✅ (CPBDIS) | ❌ |

---

## Sensitivity Analysis Targets (Phase 0)

Phase 0 should empirically answer: *at what sampling rate does each counter
provide sufficient SNR for attribution?*

Target: attribution accuracy ≥ 80% at the sampling rates listed below.

| Resource | Minimum rate | Recommended rate | Max rate (< 1% overhead) |
|---|---|---|---|
| LLC misses | 10K events/s | 100K events/s | 1M events/s |
| Memory BW | 10K events/s | 100K events/s | 500K events/s |
| NUMA remote | 1K events/s | 10K events/s | 100K events/s |
| IPC | 100K events/s | 1M events/s | 10M events/s |
| HCA fabric | N/A (polled) | 500ms interval | 100ms interval |

See `phase0/benchmark_transport.py --sweep` for measured overhead at each rate.
