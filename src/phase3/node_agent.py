#!/usr/bin/env python3
"""
phase3/node_agent.py
--------------------
Phase 3 Task 1: Per-node Kafka producer agent.

Reads TenantWindow records from the local collector socket and forwards them
to the Kafka topic for cross-node aggregation. Adds:
  - node_id stamp (for distributed join)
  - PTP-synchronized timestamp for cross-node alignment
  - Sequence numbers for gap detection

Usage:
    python3 phase3/node_agent.py --config /etc/lance/config.toml
"""

from __future__ import annotations
import json
import pickle
import signal
import socket
import struct
import sys
import time
import threading
from collections import defaultdict
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).parent.parent))
from common.config import Config
from common.models import TenantWindow
from common.utils import setup_logging, monotonic_ns

log = setup_logging()

try:
    from confluent_kafka import Producer, KafkaError
    HAS_KAFKA = True
except ImportError:
    HAS_KAFKA = False
    log.warning("confluent_kafka not available — using mock producer")


# ---------------------------------------------------------------------------
# PTP clock offset estimator
# ---------------------------------------------------------------------------

class PTPClockSync:
    """
    Estimates the offset between CLOCK_MONOTONIC_RAW (used by eBPF) and
    a cluster-synchronized reference clock (PTP CLOCK_TAI or NTP-synced wall clock).

    In production: reads /sys/class/ptp/ptp0/clock_offset_ns from the PTP device.
    Fallback: uses gettimeofday offset (NTP-synced, ~1ms accuracy).
    """

    PTP_OFFSET_PATH = Path("/sys/class/ptp/ptp0/clock_offset_ns")

    def __init__(self) -> None:
        self._offset_ns: int = 0
        self._last_update: float = 0.0
        self._update_interval_s: float = 1.0

    def get_wall_ns(self, monotonic_ns_val: int) -> int:
        """Convert a CLOCK_MONOTONIC_RAW nanosecond value to cluster-synced ns."""
        self._maybe_refresh()
        return monotonic_ns_val + self._offset_ns

    def _maybe_refresh(self) -> None:
        now = time.monotonic()
        if now - self._last_update < self._update_interval_s:
            return
        self._last_update = now
        try:
            if self.PTP_OFFSET_PATH.exists():
                self._offset_ns = int(self.PTP_OFFSET_PATH.read_text().strip())
            else:
                # Fallback: estimate from wall clock vs monotonic
                wall_ns   = time.time_ns()
                mono_ns   = time.monotonic_ns()
                self._offset_ns = wall_ns - mono_ns
        except (ValueError, OSError):
            pass


# ---------------------------------------------------------------------------
# Kafka producer wrapper
# ---------------------------------------------------------------------------

class KafkaWindowProducer:

    def __init__(self, brokers: str, topic: str, node_id: int) -> None:
        self._topic   = topic
        self._node_id = node_id
        self._seq     = 0
        self._stats   = defaultdict(int)

        if HAS_KAFKA:
            self._producer = Producer({
                "bootstrap.servers": brokers,
                "queue.buffering.max.ms": 5,     # Low latency: flush every 5 ms
                "compression.type": "lz4",
                "acks": "1",                     # Leader ack only — minimize latency
            })
        else:
            self._producer = None

    def send(self, window: TenantWindow, synced_ts_ns: int) -> None:
        self._seq += 1
        envelope = {
            "node_id":      self._node_id,
            "seq":          self._seq,
            "synced_ts_ns": synced_ts_ns,
            "window":       pickle.dumps(window).hex(),   # hex-encode for JSON
        }
        payload = json.dumps(envelope).encode()
        key = f"{self._node_id}:{window.tenant_id}".encode()

        if self._producer:
            self._producer.produce(
                topic     = self._topic,
                key       = key,
                value     = payload,
                callback  = self._delivery_callback,
            )
            self._producer.poll(0)  # Non-blocking flush of delivery callbacks
        else:
            log.debug("MockKafka send", node=self._node_id,
                      tenant=window.tenant_id, seq=self._seq)

        self._stats["sent"] += 1

    def _delivery_callback(self, err, msg) -> None:
        if err:
            log.error("Kafka delivery failed", error=str(err))
            self._stats["delivery_errors"] += 1
        else:
            self._stats["delivered"] += 1

    def flush(self, timeout_s: float = 5.0) -> None:
        if self._producer:
            remaining = self._producer.flush(timeout=timeout_s)
            if remaining > 0:
                log.warning("Kafka flush incomplete", remaining=remaining)


# ---------------------------------------------------------------------------
# Node agent
# ---------------------------------------------------------------------------

class NodeAgent:

    def __init__(self, cfg: Config) -> None:
        self._cfg      = cfg
        self._clock    = PTPClockSync()
        self._producer = KafkaWindowProducer(
            brokers  = cfg.aggregator.kafka_brokers,
            topic    = cfg.aggregator.kafka_topic_samples,
            node_id  = cfg.node_id,
        )

    def run(self) -> None:
        sock_path = self._cfg.collector.output_socket

        def _shutdown(sig, frame):
            log.info("Node agent shutting down")
            self._producer.flush()
            sys.exit(0)

        signal.signal(signal.SIGINT, _shutdown)
        signal.signal(signal.SIGTERM, _shutdown)

        log.info("Node agent starting",
                 node_id = self._cfg.node_id,
                 brokers = self._cfg.aggregator.kafka_brokers)

        while True:
            try:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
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
                        synced_ts = self._clock.get_wall_ns(window.window_end_ns)
                        self._producer.send(window, synced_ts)
            except (ConnectionRefusedError, FileNotFoundError):
                log.warning("Collector socket unavailable, retrying")
                time.sleep(2.0)


def _recv_exactly(s, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = s.recv(n - len(buf))
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="LANCE node agent")
    parser.add_argument("--config", type=str, default=None)
    args = parser.parse_args()
    cfg = Config.from_file(args.config) if args.config else Config()
    NodeAgent(cfg).run()
