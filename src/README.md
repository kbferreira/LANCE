# LANCE — Low-overhead Attribution of Noisy Co-tenant Effects

Research codebase for **"Interference Quantification and Attribution in Multi-Tenant HPC"**.

LANCE is a continuous, production-safe system that causally attributes per-tenant
performance degradation to specific co-tenant resource contention (LLC — Last-Level
Cache, memory bandwidth, NUMA — Non-Uniform Memory Access, PCIe) in shared HPC
clusters, achieving < 1% system overhead and < 50 ms attribution latency.

## Repository Layout

```
lance/
├── common/              # Shared data structures, config, logging
│   ├── config.py        # All tuneable parameters (mirrors config.toml)
│   ├── models.py        # TenantWindow, AttributionRecord, DegradationEvent, ...
│   └── utils.py         # CgroupResolver, PMU helpers, socket helpers
│
├── phase0/              # Baseline characterization
│   ├── benchmark_transport.py   # eBPF transport overhead benchmark
│   ├── interference_injector.py # Synthetic LLC/memory-BW/compute aggressor
│   └── gap_analysis.py          # PMU counter coverage gap analyzer
│
├── phase1/              # Instrumentation prototype — single node
│   ├── bpf/
│   │   ├── collector.bpf.c      # eBPF programs (PMU, tracepoints, kprobes)
│   │   ├── collector.h          # Shared structs (kernel ↔ userspace)
│   │   └── Makefile             # clang BPF compilation target
│   ├── collector_daemon.py      # Ring-buffer consumer + WindowAggregator
│   └── pmu_config.py            # Counter set management, PMU multiplexer
│
├── phase2/              # Attribution model — single node
│   ├── degradation_detector.py  # IPC rolling baseline + z-score detector
│   ├── causal_scorer.py         # Lagged cross-correlation + ConfidenceCalibrator
│   ├── false_attr_filter.py     # MPI barrier / false-positive filter
│   └── attribution_engine.py   # Top-level orchestrator
│
├── phase3/              # Multi-node distributed aggregator
│   ├── node_agent.py            # Per-node Kafka producer + PTP clock sync
│   ├── aggregator.py            # Cross-node window alignment (hold-and-wait)
│   └── fabric_collector.py     # InfiniBand HCA counter collector
│
├── phase4/              # Enforcement loop
│   ├── resctrl_controller.py    # Intel CAT / MBA via /sys/fs/resctrl
│   ├── numa_rebinder.py         # NUMA cpuset migration via cgroup v2
│   └── enforcement_loop.py     # PI controller + CAT/MBA/NUMA enforcement
│
├── phase5/              # Evaluation harness
│   ├── workload_driver.py       # HPCG, IOR, NCCL workload launcher
│   ├── ground_truth.py          # Inject known interference + capture attributions
│   ├── sensitivity_sweep.py     # Parameter sensitivity analysis
│   └── evaluator.py             # Accuracy, latency, overhead metrics vs targets
│
├── tests/               # 118 tests, 8 suites — run with: make test
│   ├── test_degradation_detector.py
│   ├── test_causal_scorer.py
│   ├── test_false_attr_filter.py
│   ├── test_resctrl_controller.py
│   ├── test_aggregator.py
│   ├── test_pmu_config.py
│   ├── test_attribution_engine.py
│   └── test_integration_pipeline.py
│
├── scripts/
│   ├── setup_env.sh             # Check/install dependencies
│   └── run_experiment.sh        # End-to-end experiment runner
│
├── docs/
│   ├── architecture.md          # System architecture and data flow
│   └── counter_sets.md          # PMU and HCA counter reference
│
├── Makefile                     # make test | sweep | bpf | run-collector | ...
└── config.toml                  # Annotated configuration reference
```

## Requirements

**All testing (no hardware required):**
- Python >= 3.10
- `pip install numpy scipy psutil`

**Single-node live collection:**
- Linux kernel >= 5.15
- Root access
- `sudo apt install python3-bcc` (BCC — BPF Compiler Collection)
- `clang >= 12`, `libbpf >= 0.8` (for BPF CO-RE compilation)

**Multi-node experiments (Phase 3):**
- Apache Kafka
- `pip install confluent-kafka`
- PTP (Precision Time Protocol) clock synchronization across nodes

## Quick Start

```bash
# Run all 118 tests (no root, no hardware)
make test

# Run Phase 0 gap analysis
python3 phase0/gap_analysis.py --no-probe

# Run sensitivity sweep (validates parameter choices, no hardware needed)
make sweep

# Single-node live run (3 terminals, requires root + kernel >= 5.15)
sudo python3 phase1/collector_daemon.py           # Terminal 1
python3 phase2/attribution_engine.py --dry-run    # Terminal 2
python3 phase4/enforcement_loop.py --dry-run      # Terminal 3

# Full experiment (baseline + colocated + enforced scenarios)
bash scripts/run_experiment.sh --workload hpcg --duration 120
```

See `docs/architecture.md` for the full system data flow, and the
**LANCE Testing Guide** (`lance_testing_guide.docx`) for step-by-step
instructions covering every task from environment setup to cluster experiments.

## Performance Targets

| Metric | Baseline target | Stretch target |
|---|---|---|
| Attribution accuracy (recall) | ≥ 80% | ≥ 90% |
| False attribution rate | ≤ 10% | ≤ 5% |
| Attribution latency P99 | ≤ 100 ms | ≤ 50 ms |
| Collector CPU overhead | ≤ 2% | ≤ 1% |
| Post-enforcement IPC recovery | ≥ 50% | ≥ 75% |

## License

Apache License 2.0. See [LICENSE](LICENSE) for details.
