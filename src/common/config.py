"""
common/config.py
----------------
System-wide configuration. All tunables live here; nothing is hard-coded
in phase modules. Load with:

    from common.config import Config
    cfg = Config.from_file("config.toml")   # or Config() for defaults
"""

from __future__ import annotations
from dataclasses import dataclass, field
from typing import Optional
import os, tomllib


@dataclass
class CollectorConfig:
    # Sampling / transport
    ring_buffer_size_pages:     int   = 512         # Must be power of 2; 2 MB default
    perf_sample_period:         int   = 100_000     # Events between PEBS samples
    window_ms:                  int   = 50          # Telemetry aggregation window
    pmu_multiplex_interval_ms:  int   = 10          # How often to rotate PMU counter sets
    max_tenants:                int   = 64          # BPF map pre-allocation
    poll_timeout_ms:            int   = 100         # Ring buffer poll timeout
    fallback_proc_interval_ms:  int   = 200         # /proc polling when BPF unavailable

    # Counter selection (see docs/counter_sets.md)
    enable_llc:         bool = True
    enable_mem_bw:      bool = True
    enable_numa:        bool = True
    enable_pcie:        bool = True
    enable_ipc:         bool = True   # Always on — IPC is the victim signal

    # Output
    output_socket:      str  = "/tmp/lance_collector.sock"
    output_buffer_size: int  = 4096  # Events to buffer before flushing


@dataclass
class AttributionConfig:
    # Degradation detection
    ipc_baseline_window_s:      float = 30.0    # Rolling window for IPC baseline (seconds)
    ipc_deviation_sigma:        float = 2.0     # Z-score threshold for degradation event
    min_ipc_drop_fraction:      float = 0.05    # Minimum relative drop to fire an event (5%)

    # Causal scorer
    max_lag_ms:                 float = 200.0   # Maximum causal lag to search (ms)
    lag_resolution_ms:          float = 10.0    # Lag grid resolution
    min_correlation:            float = 0.35    # Minimum Pearson r to consider
    attribution_window_s:       float = 2.0     # Retrospective window for cross-correlation

    # False attribution filter
    mpi_barrier_ipc_floor:      float = 0.10    # IPC below this is likely barrier wait
    min_aggressor_utilization:  float = 0.15    # Aggressor must consume >15% of resource
    confidence_threshold:       float = 0.70    # Minimum confidence for actionable records

    # Output
    attribution_socket:         str   = "/tmp/lance_engine.sock"


@dataclass
class EnforcementConfig:
    enabled:                    bool  = True
    dead_band_ipc_fraction:     float = 0.05    # Ignore degradation below 5%
    dead_band_confidence:       float = 0.70    # Ignore attribution below 70% confidence
    mba_min_throttle_pct:       int   = 10      # Minimum MBA bandwidth % (floor)
    mba_max_throttle_pct:       int   = 90      # Never throttle above this
    cat_min_ways:               int   = 2       # Minimum LLC ways to leave aggressor
    pi_kp:                      float = 0.4     # Proportional gain
    pi_ki:                      float = 0.05    # Integral gain
    control_interval_ms:        float = 50.0    # Enforcement loop tick rate
    revert_after_s:             float = 30.0    # Auto-revert if degradation clears
    resctrl_mount:              str   = "/sys/fs/resctrl"
    cpuset_mount:               str   = "/sys/fs/cgroup"


@dataclass
class AggregatorConfig:
    kafka_brokers:              str   = "localhost:9092"
    kafka_topic_samples:        str   = "hpc.counter.samples"
    kafka_topic_attributions:   str   = "hpc.attributions"
    kafka_consumer_group:       str   = "lance_aggregator"
    time_sync_tolerance_us:     int   = 500     # Max inter-node clock skew to tolerate (µs)
    join_window_ms:             int   = 100     # Window for joining fabric + compute events
    db_url:                     str   = "clickhouse://localhost:9000/lance"


@dataclass
class Config:
    collector:    CollectorConfig    = field(default_factory=CollectorConfig)
    attribution:  AttributionConfig  = field(default_factory=AttributionConfig)
    enforcement:  EnforcementConfig  = field(default_factory=EnforcementConfig)
    aggregator:   AggregatorConfig   = field(default_factory=AggregatorConfig)

    # Cluster identity
    node_id:      int  = 0
    cluster_name: str  = "testbed"
    log_level:    str  = "INFO"

    @classmethod
    def from_file(cls, path: str) -> "Config":
        """Load configuration from a TOML file. Unknown keys are silently ignored."""
        with open(path, "rb") as f:
            data = tomllib.load(f)
        cfg = cls()
        for section, section_cfg in [
            ("collector",   cfg.collector),
            ("attribution", cfg.attribution),
            ("enforcement", cfg.enforcement),
            ("aggregator",  cfg.aggregator),
        ]:
            if section in data:
                for k, v in data[section].items():
                    if hasattr(section_cfg, k):
                        setattr(section_cfg, k, v)
        for k in ("node_id", "cluster_name", "log_level"):
            if k in data:
                setattr(cfg, k, data[k])
        return cfg

    @classmethod
    def from_env(cls) -> "Config":
        """Override selected fields from environment variables (useful in containers)."""
        cfg = cls()
        if v := os.environ.get("HPC_ATTR_NODE_ID"):
            cfg.node_id = int(v)
        if v := os.environ.get("HPC_ATTR_KAFKA_BROKERS"):
            cfg.aggregator.kafka_brokers = v
        if v := os.environ.get("HPC_ATTR_LOG_LEVEL"):
            cfg.log_level = v
        return cfg
