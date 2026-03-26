#!/usr/bin/env python3
"""
phase2/attribution_engine.py
-----------------------------
Phase 2 top-level orchestrator.

Connects to the Phase 1 collector socket, processes TenantWindow records,
runs them through the degradation detector and causal scorer,
and emits AttributionRecords to its own output socket for Phase 4.

Usage:
    python3 phase2/attribution_engine.py
    python3 phase2/attribution_engine.py --input /tmp/lance_collector.sock
    python3 phase2/attribution_engine.py --dry-run   # print attributions, no socket
"""

from __future__ import annotations
import argparse
import pickle
import signal
import socket
import struct
import sys
import threading
import time
from collections import defaultdict
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).parent.parent))
from common.config import Config
from common.models import TenantWindow, DegradationEvent, AttributionRecord
from common.utils import setup_logging, monotonic_ns

from phase2.degradation_detector import DegradationDetector
from phase2.causal_scorer import CausalScorer
from phase2.false_attr_filter import FalseAttributionFilter

log = setup_logging()


# ---------------------------------------------------------------------------
# Input: read TenantWindow records from collector socket
# ---------------------------------------------------------------------------

def window_reader(sock_path: str):
    """Generator yielding TenantWindow objects from the collector socket."""
    while True:
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
                log.info("Connecting to collector", path=sock_path)
                s.connect(sock_path)
                log.info("Connected to collector")
                while True:
                    header = _recv_exactly(s, 4)
                    if not header:
                        break
                    (length,) = struct.unpack(">I", header)
                    data = _recv_exactly(s, length)
                    if not data:
                        break
                    window = pickle.loads(data)
                    yield window
        except (ConnectionRefusedError, FileNotFoundError):
            log.warning("Collector socket not available, retrying in 2s")
            time.sleep(2.0)
        except Exception as e:
            log.error("Reader error", error=str(e))
            time.sleep(1.0)


def _recv_exactly(s: socket.socket, n: int) -> Optional[bytes]:
    buf = bytearray()
    while len(buf) < n:
        chunk = s.recv(n - len(buf))
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


# ---------------------------------------------------------------------------
# Output: emit AttributionRecords to downstream consumers
# ---------------------------------------------------------------------------

class AttributionServer:
    """Unix socket server that streams AttributionRecord objects to consumers."""

    def __init__(self, path: str) -> None:
        self._path    = path
        self._clients: list[socket.socket] = []
        self._lock    = threading.Lock()

    def start(self) -> None:
        import os
        if os.path.exists(self._path):
            os.unlink(self._path)
        self._server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._server.bind(self._path)
        self._server.listen(8)
        threading.Thread(target=self._accept_loop, daemon=True).start()
        log.info("Attribution socket listening", path=self._path)

    def _accept_loop(self) -> None:
        while True:
            try:
                conn, _ = self._server.accept()
                with self._lock:
                    self._clients.append(conn)
            except OSError:
                break

    def emit(self, record: AttributionRecord) -> None:
        data = pickle.dumps(record)
        header = struct.pack(">I", len(data))
        payload = header + data
        with self._lock:
            dead = []
            for client in self._clients:
                try:
                    client.sendall(payload)
                except (BrokenPipeError, OSError):
                    dead.append(client)
            for d in dead:
                self._clients.remove(d)
                d.close()

    def stop(self) -> None:
        try:
            self._server.close()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------

class AttributionEngine:

    def __init__(self, cfg: Config, dry_run: bool = False) -> None:
        self._cfg    = cfg
        self._dry_run = dry_run
        acfg = cfg.attribution

        self._detector = DegradationDetector(acfg)
        self._scorer   = CausalScorer(acfg)
        self._filter   = FalseAttributionFilter(acfg)
        self._server   = None if dry_run else AttributionServer(acfg.attribution_socket)

        self._stats = defaultdict(int)

        # Wire degradation detector output to scorer
        self._detector.on_event = self._handle_degradation

        # Pending degradation events queue (processed asynchronously)
        self._pending: list[DegradationEvent] = []
        self._pending_lock = threading.Lock()

    def _handle_degradation(self, event: DegradationEvent) -> None:
        with self._pending_lock:
            self._pending.append(event)

    def _score_pending(self) -> None:
        with self._pending_lock:
            pending, self._pending = self._pending, []

        for event in pending:
            t0 = monotonic_ns()
            candidates = self._scorer.score(event)
            accepted, results = self._filter.filter(candidates)

            self._stats["degradations_processed"] += 1
            self._stats["attributions_generated"] += len(accepted)
            self._stats["attributions_filtered"]  += len(candidates) - len(accepted)

            for record in accepted:
                lat_ms = (monotonic_ns() - event.detected_at_ns) / 1e6
                self._stats["total_attribution_latency_ms"] += lat_ms

                if self._dry_run:
                    print(
                        f"[ATTR] victim={record.victim_tenant_id:20s} "
                        f"aggressor={record.aggressor_tenant_id:20s} "
                        f"resource={record.resource_type.name:12s} "
                        f"score={record.attribution_score:.3f} "
                        f"conf={record.confidence:.3f} "
                        f"lag={record.lag_ms:.0f}ms "
                        f"e2e_lat={lat_ms:.0f}ms"
                    )
                else:
                    self._server.emit(record)

            if not accepted and candidates:
                log.debug("All candidates filtered",
                          victim     = event.tenant_id,
                          candidates = len(candidates))

    def run(self, input_socket: str) -> None:
        if not self._dry_run and self._server:
            self._server.start()

        def _shutdown(sig, frame):
            log.info("Shutdown signal")
            if self._server:
                self._server.stop()
            n  = self._stats["degradations_processed"]
            a  = self._stats["attributions_generated"]
            ms = self._stats["total_attribution_latency_ms"]
            avg_lat = ms / max(a, 1)
            log.info("Engine stopped",
                     degradations = n,
                     attributions = a,
                     avg_latency_ms = f"{avg_lat:.1f}")
            sys.exit(0)

        signal.signal(signal.SIGINT, _shutdown)
        signal.signal(signal.SIGTERM, _shutdown)

        log.info("Attribution engine starting",
                 node_id  = self._cfg.node_id,
                 input    = input_socket,
                 dry_run  = self._dry_run)

        for window in window_reader(input_socket):
            self._stats["windows_ingested"] += 1

            # Feed into scorer's time series store
            self._scorer.ingest_window(window)

            # Run degradation detection
            self._detector.ingest(window)

            # Score any pending degradation events
            self._score_pending()

            # Periodic stats
            if self._stats["windows_ingested"] % 1000 == 0:
                log.info("Engine stats", **dict(self._stats))


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="LANCE engine"
    )
    parser.add_argument("--config",   type=str, default=None)
    parser.add_argument("--input",    type=str, default=None,
                        help="Collector socket path (overrides config)")
    parser.add_argument("--dry-run",  action="store_true")
    args = parser.parse_args()

    cfg = Config.from_file(args.config) if args.config else Config()
    input_sock = args.input or cfg.collector.output_socket

    engine = AttributionEngine(cfg, dry_run=args.dry_run)
    engine.run(input_sock)


if __name__ == "__main__":
    main()
