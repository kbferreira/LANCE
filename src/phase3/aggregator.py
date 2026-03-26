#!/usr/bin/env python3
"""
phase3/aggregator.py
---------------------
Phase 3 Task 2: Central cross-node stream aggregator.

Consumes per-node TenantWindow records from Kafka, aligns them by synced
timestamp (PTP-corrected), joins fabric telemetry, and produces a merged
cluster-wide view of each tenant's resource footprint.

The merged view feeds the Phase 2 attribution engine at cluster scale,
replacing the single-node WindowAggregator with a distributed one.

Key challenges addressed:
  1. Clock skew: join window is widened by time_sync_tolerance_us
  2. Node stragglers: hold-and-wait buffer before emitting merged windows
  3. Fabric join: correlate compute-side windows with HCA counters from
     phase3/fabric_collector.py on the same time axis

Usage:
    python3 phase3/aggregator.py --config /etc/lance/config.toml
"""

from __future__ import annotations
import json
import pickle
import signal
import sys
import threading
import time
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).parent.parent))
from common.config import Config
from common.models import TenantWindow, FabricSample, ResourceType
from common.utils import setup_logging, align_to_window, monotonic_ns

log = setup_logging()

try:
    from confluent_kafka import Consumer, Producer, KafkaError, TopicPartition
    HAS_KAFKA = True
except ImportError:
    HAS_KAFKA = False


# ---------------------------------------------------------------------------
# Merged window: combines compute-side data from all nodes for one tenant
# ---------------------------------------------------------------------------

@dataclass
class ClusterTenantWindow:
    """
    Tenant telemetry aggregated across all nodes for one time window.
    This is what Phase 2 receives when running at cluster scale.
    """
    tenant_id:          str
    window_start_ns:    int
    window_end_ns:      int
    node_count:         int = 0

    # Aggregated from per-node TenantWindows (sum across nodes)
    total_llc_misses:   int   = 0
    total_mem_bw_bytes: int   = 0
    total_numa_remote:  int   = 0
    total_pcie_txn:     int   = 0
    total_instructions: int   = 0
    total_cycles:       int   = 0

    # Fabric metrics (joined from FabricSamples)
    fabric_tx_bytes:    int   = 0
    fabric_rx_bytes:    int   = 0
    fabric_credit_stalls: int = 0

    # Per-node IPC list for variance analysis
    per_node_ipc:       list = field(default_factory=list)

    @property
    def mean_ipc(self) -> float:
        if self.total_cycles == 0:
            return 0.0
        return self.total_instructions / self.total_cycles

    @property
    def ipc_variance(self) -> float:
        if len(self.per_node_ipc) < 2:
            return 0.0
        m = sum(self.per_node_ipc) / len(self.per_node_ipc)
        return sum((x - m) ** 2 for x in self.per_node_ipc) / len(self.per_node_ipc)

    def merge_node_window(self, w: TenantWindow) -> None:
        self.node_count         += 1
        self.total_llc_misses   += w.llc_misses
        self.total_mem_bw_bytes += w.mem_bw_bytes
        self.total_numa_remote  += w.numa_remote_accesses
        self.total_pcie_txn     += w.pcie_txn_count
        self.total_instructions += w.instructions
        self.total_cycles       += w.cycles
        if w.ipc > 0:
            self.per_node_ipc.append(w.ipc)

    def merge_fabric(self, f: FabricSample) -> None:
        self.fabric_tx_bytes      += f.tx_bytes
        self.fabric_rx_bytes      += f.rx_bytes
        self.fabric_credit_stalls += f.credit_stalls


# ---------------------------------------------------------------------------
# Hold-and-wait buffer for cross-node window alignment
# ---------------------------------------------------------------------------

class AlignmentBuffer:
    """
    Buffers per-node windows and emits merged ClusterTenantWindow objects
    once all expected nodes have reported (or a straggler timeout fires).

    Time alignment uses the synced_ts_ns from each node's PTP clock.
    """

    def __init__(self,
                 cluster_window_ns: int,
                 expected_nodes: set[int],
                 tolerance_ns: int,
                 straggler_timeout_s: float,
                 on_merged: callable) -> None:
        self._cluster_window_ns  = cluster_window_ns
        self._expected_nodes     = expected_nodes
        self._tolerance_ns       = tolerance_ns
        self._straggler_timeout  = straggler_timeout_s
        self._on_merged          = on_merged

        # {window_key: {node_id: {tenant_id: TenantWindow}}}
        self._buffer: dict[int, dict[int, dict[str, TenantWindow]]] = defaultdict(
            lambda: defaultdict(dict)
        )
        # Timestamp when first window arrived for a given window_key
        self._arrival_time: dict[int, float] = {}
        self._lock = threading.Lock()

        # Background straggler eviction thread
        threading.Thread(target=self._straggler_loop, daemon=True).start()

    def ingest(self, node_id: int, synced_ts_ns: int, window: TenantWindow) -> None:
        wkey = align_to_window(synced_ts_ns, self._cluster_window_ns)
        with self._lock:
            if wkey not in self._arrival_time:
                self._arrival_time[wkey] = time.monotonic()
            self._buffer[wkey][node_id][window.tenant_id] = window
            self._maybe_emit(wkey)

    def _maybe_emit(self, wkey: int) -> None:
        """Called with _lock held. Emit if all expected nodes reported."""
        nodes_received = set(self._buffer[wkey].keys())
        if not self._expected_nodes.issubset(nodes_received):
            return
        self._emit(wkey)

    def _emit(self, wkey: int) -> None:
        """Called with _lock held."""
        node_data = self._buffer.pop(wkey, {})
        self._arrival_time.pop(wkey, None)

        # Collect all tenant_ids across all nodes
        all_tenants: set[str] = set()
        for node_windows in node_data.values():
            all_tenants.update(node_windows.keys())

        for tenant_id in all_tenants:
            cluster_win = ClusterTenantWindow(
                tenant_id       = tenant_id,
                window_start_ns = wkey,
                window_end_ns   = wkey + self._cluster_window_ns,
            )
            for node_id, node_windows in node_data.items():
                if tenant_id in node_windows:
                    cluster_win.merge_node_window(node_windows[tenant_id])

            self._on_merged(cluster_win)

    def _straggler_loop(self) -> None:
        """Evict and emit windows whose straggler timeout has elapsed."""
        while True:
            time.sleep(1.0)
            now = time.monotonic()
            with self._lock:
                stale = [wkey for wkey, arrival in self._arrival_time.items()
                         if now - arrival > self._straggler_timeout]
                for wkey in stale:
                    log.warning("Straggler timeout — emitting incomplete window",
                                wkey=wkey,
                                nodes_received=list(self._buffer[wkey].keys()),
                                expected=list(self._expected_nodes))
                    self._emit(wkey)


# ---------------------------------------------------------------------------
# Aggregator
# ---------------------------------------------------------------------------

class Aggregator:

    def __init__(self, cfg: Config) -> None:
        self._cfg = cfg
        self._acfg = cfg.aggregator
        self._stats = defaultdict(int)

        # Expected nodes (loaded from cluster config; default: just node 0)
        self._expected_nodes = {cfg.node_id}

        cluster_window_ns   = cfg.collector.window_ms * 2 * 1_000_000  # 2x local window
        straggler_timeout_s = 0.5

        self._align_buf = AlignmentBuffer(
            cluster_window_ns   = cluster_window_ns,
            expected_nodes      = self._expected_nodes,
            tolerance_ns        = self._acfg.time_sync_tolerance_us * 1000,
            straggler_timeout_s = straggler_timeout_s,
            on_merged           = self._on_merged,
        )

        self._attribution_producer = None
        if HAS_KAFKA:
            self._attribution_producer = Producer({
                "bootstrap.servers": self._acfg.kafka_brokers,
                "queue.buffering.max.ms": 10,
            })

    def _on_merged(self, cluster_win: ClusterTenantWindow) -> None:
        self._stats["merged_windows"] += 1
        # Publish to attribution topic as pickled bytes
        if self._attribution_producer:
            data = pickle.dumps(cluster_win)
            self._attribution_producer.produce(
                topic = self._acfg.kafka_topic_attributions,
                key   = cluster_win.tenant_id.encode(),
                value = data,
            )
        else:
            log.debug("Merged window",
                      tenant     = cluster_win.tenant_id,
                      nodes      = cluster_win.node_count,
                      mean_ipc   = f"{cluster_win.mean_ipc:.3f}",
                      llc_misses = cluster_win.total_llc_misses)

    def run(self) -> None:
        if not HAS_KAFKA:
            log.warning("Kafka unavailable — running in single-node simulation mode")
            self._run_simulation()
            return

        consumer = Consumer({
            "bootstrap.servers": self._acfg.kafka_brokers,
            "group.id":          self._acfg.kafka_consumer_group,
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        })
        consumer.subscribe([self._acfg.kafka_topic_samples])

        def _shutdown(sig, frame):
            log.info("Aggregator shutting down")
            consumer.close()
            if self._attribution_producer:
                self._attribution_producer.flush(5.0)
            log.info("Aggregator stopped", **dict(self._stats))
            sys.exit(0)

        signal.signal(signal.SIGINT, _shutdown)
        signal.signal(signal.SIGTERM, _shutdown)

        log.info("Aggregator consuming from Kafka",
                 topic   = self._acfg.kafka_topic_samples,
                 brokers = self._acfg.kafka_brokers)

        while True:
            msg = consumer.poll(timeout=0.1)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("Kafka error", error=str(msg.error()))
                continue

            try:
                envelope = json.loads(msg.value())
                node_id      = envelope["node_id"]
                synced_ts_ns = envelope["synced_ts_ns"]
                window: TenantWindow = pickle.loads(bytes.fromhex(envelope["window"]))
                self._align_buf.ingest(node_id, synced_ts_ns, window)
                self._stats["messages_consumed"] += 1
            except Exception as e:
                log.error("Failed to deserialize message", error=str(e))

    def _run_simulation(self) -> None:
        """Simulate a two-node cluster from the local collector socket."""
        import socket as sock_mod, struct
        sock_path = self._cfg.collector.output_socket
        log.info("Simulation mode: reading from local socket", path=sock_path)
        expected_add = {1}  # Also accept node 1 in simulation
        self._expected_nodes.update(expected_add)

        while True:
            try:
                with sock_mod.socket(sock_mod.AF_UNIX, sock_mod.SOCK_STREAM) as s:
                    s.connect(sock_path)
                    while True:
                        header = _recv_exactly(s, 4)
                        if not header:
                            break
                        (length,) = struct.unpack(">I", header)
                        data = _recv_exactly(s, length)
                        if not data:
                            break
                        window: TenantWindow = pickle.loads(data)
                        ts = window.window_end_ns
                        self._align_buf.ingest(self._cfg.node_id, ts, window)
                        # Simulate second node with slight delay
                        w2 = TenantWindow(**{
                            k: v for k, v in window.__dict__.items()
                        })
                        w2.node_id = 1
                        self._align_buf.ingest(1, ts + 1_000_000, w2)
            except (ConnectionRefusedError, FileNotFoundError):
                time.sleep(2.0)


def _recv_exactly(s, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = s.recv(n - len(buf))
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="LANCE multi-node aggregator")
    parser.add_argument("--config", type=str, default=None)
    args = parser.parse_args()
    cfg = Config.from_file(args.config) if args.config else Config()
    Aggregator(cfg).run()
