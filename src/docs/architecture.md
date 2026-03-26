# LANCE — System Architecture


## Overview

The attribution system is a streaming pipeline: raw kernel events flow left to right
through collection, detection, scoring, filtering, and enforcement.

**Key terms used in this document:**
LLC (Last-Level Cache), IPC (Instructions Per Cycle), PMU (Performance Monitoring
Unit), BPF (Berkeley Packet Filter / eBPF), NUMA (Non-Uniform Memory Access),
CAT (Cache Allocation Technology), MBA (Memory Bandwidth Allocation),
CLOS (Class of Service), BCC (BPF Compiler Collection), MPI (Message Passing
Interface), RSS (Resident Set Size), PI (Proportional-Integral controller),
SLA (Service Level Agreement), MMIO (Memory-Mapped I/O), FP (False Positive).

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  KERNEL (per CPU)                                                           │
│                                                                             │
│  PMU overflow  ──►  handle_pmu_sample()  ─┐                               │
│  IPC sample    ──►  handle_ipc_sample()   ├──► BPF ring buffer             │
│  NUMA migrate  ──►  trace_numa_migration() ┤    (512 pages / 2 MB)         │
│  Direct reclaim──►  trace_direct_reclaim() ┤                               │
│  futex wait    ──►  trace_barrier_enter()  ┘                               │
└───────────────────────────────────┬────────────────────────────────────────┘
                                    │  ring_buffer_poll()
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  phase1/collector_daemon.py                                                 │
│                                                                             │
│  BPFCollector                                                               │
│    └── cgroup_id → tenant_id  (CgroupResolver)                             │
│    └── WindowAggregator  ──────────► TenantWindow  (50 ms windows)         │
│                                          │                                  │
│  FallbackCollector (/proc)  ────────────┘                                  │
│                                          │                                  │
│  SocketServer  ◄─────────────────────────┘  (Unix socket, length-prefixed) │
└───────────────────────────────────┬────────────────────────────────────────┘
                                    │  pickle(TenantWindow)
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  phase2/attribution_engine.py                                               │
│                                                                             │
│  ┌─────────────────────────┐     ┌──────────────────────────────────────┐  │
│  │  DegradationDetector    │     │  CausalScorer                        │  │
│  │                         │     │                                      │  │
│  │  per-tenant:            │     │  per-(tenant, resource):             │  │
│  │  SlidingWindowBaseline  │     │  TimeSeries ring buffer (1000 pts)   │  │
│  │  (30s lookback)         │     │                                      │  │
│  │                         │     │  lagged_cross_correlation()          │  │
│  │  Welford online stats   │     │  max_lag=200ms, step=10ms            │  │
│  │  z-score > 2σ + 5% drop │     │                                      │  │
│  │  + burst threshold=2    │     │  scores all (victim, aggressor, res) │  │
│  └──────────┬──────────────┘     └──────────────┬───────────────────────┘  │
│             │ DegradationEvent                  │ [AttributionRecord]       │
│             └──────────────────────────────────►│                           │
│                                                  ▼                          │
│                                  ┌──────────────────────────────────────┐  │
│                                  │  FalseAttributionFilter              │  │
│                                  │                                      │  │
│                                  │  - barrier wait check                │  │
│                                  │  - aggressor utilization check       │  │
│                                  │  - lag direction check (causal order)│  │
│                                  │  - IPC drop magnitude check          │  │
│                                  │  - resource type validity            │  │
│                                  └──────────────┬───────────────────────┘  │
│                                                  │ accepted AttributionRecord│
│  AttributionServer  ◄────────────────────────────┘                         │
│  (Unix socket)                                                              │
└───────────────────────────────────┬────────────────────────────────────────┘
                                    │  pickle(AttributionRecord)
                          ┌─────────┴──────────┐
                          │                    │
                          ▼                    ▼
         ┌─────────────────────┐   ┌───────────────────────────┐
         │  phase4/            │   │  phase3/ (multi-node)     │
         │  enforcement_loop.py│   │                           │
         │                     │   │  NodeAgent                │
         │  PIController       │   │  (Kafka producer)         │
         │  (Kp=0.4, Ki=0.05)  │   │       │                   │
         │       │             │   │       ▼                   │
         │       ▼             │   │  Aggregator               │
         │  ResctrlController  │   │  AlignmentBuffer          │
         │  - CAT way mask     │   │  (straggler timeout 0.5s) │
         │  - MBA throttle %   │   │       │                   │
         │       │             │   │       ▼                   │
         │  NUMARebinder       │   │  ClusterTenantWindow      │
         │  - cpuset.mems      │   │  (merged, all nodes)      │
         │  - cpuset.cpus      │   └───────────────────────────┘
         │       │             │
         │  auto-revert        │
         │  (30s or IPC recov) │
         └─────────────────────┘
```

---

## Component Responsibilities

### `phase1/collector_daemon.py` — BPFCollector + WindowAggregator

**Input:** eBPF ring buffer events (kernel)
**Output:** `TenantWindow` objects on Unix socket

Key responsibilities:
- Load and attach eBPF programs via BCC
- Drain ring buffer at configurable poll interval (default 100 ms)
- Resolve `cgroup_id → tenant_id` via `CgroupResolver`
- Aggregate raw counter deltas into `TenantWindow` objects (50 ms windows)
- Fall back to `/proc` polling when BPF is unavailable

**Overhead target:** < 1% CPU, < 64 MB RSS

---

### `phase2/degradation_detector.py` — DegradationDetector

**Input:** `TenantWindow` stream
**Output:** `DegradationEvent` when a tenant's IPC drops below baseline

Algorithm:
1. Maintain a `SlidingWindowBaseline` per (tenant, node) with 30s lookback
2. On each window: snapshot baseline stats **before** adding new sample
3. Compute z-score against pre-update baseline to avoid dilution
4. Require `z < -2σ` AND `IPC_drop > 5%` AND `burst_threshold=2` consecutive windows
5. Suppress events when `IPC < 0.10` (MPI barrier wait heuristic)

**Why snapshot-before-update matters:** If degraded samples are added to the baseline
before computing z-score, the baseline mean shifts down, z-score approaches zero, and
detection fails. This was caught by test `test_fires_after_sustained_degradation`.

---

### `phase2/causal_scorer.py` — CausalScorer

**Input:** `TenantWindow` stream (for time series history) + `DegradationEvent`
**Output:** ranked list of `AttributionRecord` objects

Algorithm:
1. Maintain per-(tenant, resource) `TimeSeries` ring buffers (1000 points)
2. On `DegradationEvent`: extract 2s retrospective window of history
3. For each (aggressor, resource) pair: compute `lagged_cross_correlation`
   with aggressor consumption leading victim IPC degradation (inverted)
4. Search lags 0..200ms at 10ms resolution
5. Score = peak Pearson r; filter by `min_correlation=0.35`
6. Map r → confidence via logistic function (calibrated in Phase 5)

**Computational cost:** ~5 ms per attribution query for 10 tenants × 4 resources
(pure Python, no numpy required for portability).

---

### `phase2/false_attr_filter.py` — FalseAttributionFilter

**Input:** `[AttributionRecord]` (raw, from scorer)
**Output:** `([accepted_records], [FilterResult])` with audit trail

Five filter checks applied in sequence. Any failure rejects the record:

| Check | Rejects when | Confidence multiplier |
|---|---|---|
| `barrier_wait` | victim IPC < 0.10 (MPI barrier) | 0.0 |
| `aggressor_utilization` | aggressor resource < 15% | 0.0 |
| `lag_direction` | lag < −5ms (reverse causation) | 0.0 |
| `ipc_drop_magnitude` | IPC drop < 5% | 0.0 |
| `resource_type_validity` | aggressor signal is COMPUTE_IPC | 0.0 |

Surviving records have confidence adjusted by the product of non-zero multipliers.
Records below `confidence_threshold=0.70` are rejected post-filter.

---

### `phase4/resctrl_controller.py` — ResctrlController

**Input:** enforcement decisions (MBA %, CAT way count)
**Output:** writes to `/sys/fs/resctrl/<clos>/schemata`

Each tenant gets one CLOS group, created on first enforcement.
Schemata format: `L3:0=<cbm_hex>\nMB:0=<pct>\n`

**Reconfiguration latency:** < 100 µs (hardware register write via sysfs MMIO)

---

### `phase4/enforcement_loop.py` — EnforcementLoop + PIController

**Input:** `AttributionRecord` stream from Phase 2
**Output:** enforcement actions applied to resctrl / cpuset

Control law (per aggressor × resource):
```
error(t)    = victim_ipc_drop_fraction
integral(t) = clip(integral(t-1) + error(t)*dt, [0, output_max/Ki])
output(t)   = Kp * error(t) + Ki * integral(t)  ← throttle magnitude [0, 1]
```

MBA mapping: `throttle_pct = 100 - output * (100 - mba_min_pct)`

Auto-revert conditions (checked every 50 ms):
- Victim IPC recovered to ≥ 95% of baseline, OR
- Enforcement has been active for ≥ 30 seconds

---

## Data Flow Timing Budget

```
eBPF probe fires
    ↓  < 1 µs   (ring buffer write)
Ring buffer drained
    ↓  0–100 ms  (poll interval)
TenantWindow emitted
    ↓  < 1 ms   (socket write)
DegradationDetector ingests window
    ↓  < 0.1 ms (sliding window update + z-score)
DegradationEvent emitted (if fired)
    ↓  < 5 ms   (cross-correlation over 2s retrospective)
CausalScorer produces records
    ↓  < 1 ms   (5 filter checks)
FalseAttributionFilter accepts/rejects
    ↓  < 1 ms   (socket write)
EnforcementLoop receives record
    ↓  < 0.1 ms (PI controller update)
resctrl schemata written
    ↓  < 100 µs (kernel MMIO)
Hardware applies new allocation

────────────────────────────────────────────────────────
Total worst-case (poll-dominated): ~110 ms
Total best-case: ~7 ms (ring buffer drained in same poll cycle)
Research target: P99 < 50 ms (requires poll interval ≤ 40 ms)
```

To hit the 50 ms stretch target, set `poll_timeout_ms=40` in config
(vs. the default 100 ms which targets the 100 ms baseline target).

---

## Configuration Knobs Most Likely to Require Tuning

| Parameter | Default | Effect | Tune if... |
|---|---|---|---|
| `window_ms` | 50 | Telemetry granularity | Increase for noisy signals, decrease for tighter latency |
| `ipc_baseline_window_s` | 30 | Baseline lookback | Decrease for fast-changing workloads |
| `ipc_deviation_sigma` | 2.0 | Detection sensitivity | Decrease to catch smaller degradations (more FP risk) |
| `max_lag_ms` | 200 | Causal search depth | Increase for slow interference propagation |
| `confidence_threshold` | 0.70 | Attribution action gate | Decrease to be more aggressive, increase to be conservative |
| `mba_min_throttle_pct` | 10 | Enforcement floor | Increase if throttling too aggressively hurts aggressor SLA |
| `revert_after_s` | 30 | Max enforcement duration | Decrease for faster recovery cycles |
| `poll_timeout_ms` | 100 | Ring buffer drain rate | Decrease to 40 ms for < 50 ms attribution latency target |

---

## Multi-Node Extension (Phase 3)

In the multi-node configuration, the single-node pipeline above runs on each node,
with one additional tier:

```
Node 0: BPFCollector → WindowAggregator → NodeAgent (Kafka producer)
Node 1: BPFCollector → WindowAggregator → NodeAgent (Kafka producer)
  ...
Node N: BPFCollector → WindowAggregator → NodeAgent (Kafka producer)
                                                  │
                                                  ▼
                              Central aggregator: AlignmentBuffer
                              (hold-and-wait, straggler timeout 0.5s)
                                                  │
                                                  ▼
                              ClusterTenantWindow (merged, all nodes)
                                                  │
                                                  ▼
                              Phase 2 attribution engine (same as single-node)
```

Time synchronization: Each node's `NodeAgent` uses `PTPClockSync` to convert
`CLOCK_MONOTONIC_RAW` (eBPF kernel time) to a cluster-synchronized wall clock
before forwarding to Kafka. The `AlignmentBuffer` buckets windows by synced
timestamp, tolerating up to `time_sync_tolerance_us=500 µs` of inter-node skew.
