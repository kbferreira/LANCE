#!/usr/bin/env python3
"""
phase1/collector_daemon.py
---------------------------
Phase 1: Userspace ring buffer consumer and telemetry aggregator.

Responsibilities:
  1. Load eBPF programs (via BCC or libbpf skeleton)
  2. Attach to PMU events, tracepoints, and kprobes
  3. Drain ring buffer, tag events with cgroup→tenant identity
  4. Aggregate raw events into TenantWindow objects (configurable window)
  5. Emit TenantWindow records to a Unix socket for Phase 2

Fallback: if BPF is unavailable (no root, old kernel), reads from
  /proc/PID/status and perf-stat polling at reduced accuracy.

Usage:
    sudo python3 phase1/collector_daemon.py
    sudo python3 phase1/collector_daemon.py --config /etc/lance/config.toml
    sudo python3 phase1/collector_daemon.py --dry-run   # print events, no socket
"""

from __future__ import annotations
import argparse
import ctypes
import json
import os
import pickle
import signal
import socket
import sys
import time
import threading
from collections import defaultdict
from pathlib import Path
from typing import Optional

# Ensure common/ is importable regardless of working directory
sys.path.insert(0, str(Path(__file__).parent.parent))
from common.config import Config
from common.models import (
    CounterSample, IPCSample, TenantWindow,
    ResourceType, WorkloadClass,
)
from common.utils import (
    setup_logging, CgroupResolver, get_online_cpus,
    monotonic_ns, ns_to_ms, align_to_window, send_record,
)

try:
    from bcc import BPF, PerfType, PerfHWConfig, PerfSWConfig
    HAS_BCC = True
except ImportError:
    HAS_BCC = False

log = setup_logging()


# ---------------------------------------------------------------------------
# ctypes mirror of struct counter_event from collector.h
# ---------------------------------------------------------------------------

class CounterEventC(ctypes.Structure):
    _pack_ = 1
    _fields_ = [
        ("timestamp_ns",   ctypes.c_uint64),
        ("cgroup_id",      ctypes.c_uint64),
        ("counter_value",  ctypes.c_uint64),
        ("cpu_id",         ctypes.c_uint32),
        ("pid",            ctypes.c_uint32),
        ("sample_period",  ctypes.c_uint64),
        ("event_type",     ctypes.c_uint8),
        ("resource_type",  ctypes.c_uint8),
        ("pmu_slot",       ctypes.c_uint8),
        ("_pad",           ctypes.c_uint8),
    ]


EVENT_COUNTER        = 0
EVENT_IPC            = 1
EVENT_NUMA_MIGRATION = 2
EVENT_MEM_RECLAIM    = 3
EVENT_BARRIER_ENTER  = 4


# ---------------------------------------------------------------------------
# PMU counter configuration
# ---------------------------------------------------------------------------

# Maps ResourceType → (perf_type, perf_config, period)
# These are the hardware events to attach to.
PMU_COUNTER_CONFIGS = {
    ResourceType.LLC: [
        # LLC misses: primary attribution signal
        ("PERF_TYPE_HARDWARE", "PERF_COUNT_HW_CACHE_MISSES", 100_000),
        ("PERF_TYPE_HARDWARE", "PERF_COUNT_HW_CACHE_REFERENCES", 100_000),
    ],
    ResourceType.MEMORY_BW: [
        # Offcore requests proxy for memory bandwidth
        ("PERF_TYPE_RAW", 0x60D1, 100_000),   # MEM_LOAD_RETIRED.L3_MISS (Intel)
    ],
    ResourceType.COMPUTE_IPC: [
        ("PERF_TYPE_HARDWARE", "PERF_COUNT_HW_INSTRUCTIONS", 1_000_000),
        ("PERF_TYPE_HARDWARE", "PERF_COUNT_HW_CPU_CYCLES",   1_000_000),
    ],
}


# ---------------------------------------------------------------------------
# Window aggregator
# ---------------------------------------------------------------------------

class WindowAggregator:
    """
    Accumulates raw counter events into TenantWindow objects.
    Emits a completed window when it rolls over the window boundary.
    """

    def __init__(self, window_ns: int, node_id: int,
                 on_window: callable) -> None:
        self._window_ns = window_ns
        self._node_id   = node_id
        self._on_window = on_window    # callback(TenantWindow)
        self._windows: dict[tuple[str, int], TenantWindow] = {}
        self._lock = threading.Lock()

    def ingest(self, tenant_id: str, resource: ResourceType,
               value: int, ts_ns: int) -> None:
        window_start = align_to_window(ts_ns, self._window_ns)
        key = (tenant_id, window_start)

        with self._lock:
            if key not in self._windows:
                # Evict stale open windows before adding new ones
                self._evict_stale(ts_ns)
                self._windows[key] = TenantWindow(
                    tenant_id       = tenant_id,
                    node_id         = self._node_id,
                    window_start_ns = window_start,
                    window_end_ns   = window_start + self._window_ns,
                )

            w = self._windows[key]

            if resource == ResourceType.LLC:
                w.llc_misses += value
            elif resource == ResourceType.MEMORY_BW:
                w.mem_bw_bytes += value * 64    # cache line = 64 bytes
            elif resource == ResourceType.NUMA_REMOTE:
                w.numa_remote_accesses += value
            elif resource == ResourceType.PCIE:
                w.pcie_txn_count += value
            elif resource == ResourceType.COMPUTE_IPC:
                w.instructions += value

    def ingest_cycles(self, tenant_id: str, cycles: int, ts_ns: int) -> None:
        window_start = align_to_window(ts_ns, self._window_ns)
        key = (tenant_id, window_start)
        with self._lock:
            if key in self._windows:
                self._windows[key].cycles += cycles

    def _evict_stale(self, now_ns: int) -> None:
        """Emit and remove windows that ended > 2 window periods ago."""
        cutoff = now_ns - 2 * self._window_ns
        to_emit = [k for k, w in self._windows.items()
                   if w.window_end_ns < cutoff]
        for k in to_emit:
            self._on_window(self._windows.pop(k))

    def flush_all(self) -> None:
        with self._lock:
            for w in self._windows.values():
                self._on_window(w)
            self._windows.clear()


# ---------------------------------------------------------------------------
# BPF-backed collector
# ---------------------------------------------------------------------------

class BPFCollector:
    """
    Loads the eBPF programs via BCC, attaches to PMU events and tracepoints,
    and drives the ring buffer poll loop.
    """

    BPF_SOURCE_PATH = Path(__file__).parent / "bpf" / "collector.bpf.c"

    def __init__(self, cfg: Config, aggregator: WindowAggregator,
                 cgroup_resolver: CgroupResolver) -> None:
        self._cfg      = cfg
        self._agg      = aggregator
        self._resolver = cgroup_resolver
        self._bpf: Optional["BPF"] = None
        self._running  = False
        self._stats    = defaultdict(int)

    def load(self) -> None:
        if not HAS_BCC:
            raise RuntimeError("BCC not available — use FallbackCollector")

        source = self.BPF_SOURCE_PATH.read_text()
        defines = (f"#define MAX_TENANTS {self._cfg.collector.max_tenants}\n"
                   f"#define RING_BUF_PAGES {self._cfg.collector.ring_buffer_size_pages}\n")
        self._bpf = BPF(text=defines + source)
        log.info("BPF programs loaded")

        self._attach_pmu_events()
        self._attach_tracepoints()
        log.info("BPF programs attached")

    def _attach_pmu_events(self) -> None:
        b = self._bpf
        cc = self._cfg.collector

        if cc.enable_ipc:
            b.attach_perf_event(
                ev_type   = PerfType.HARDWARE,
                ev_config = PerfHWConfig.INSTRUCTIONS,
                fn_name   = "handle_ipc_sample",
                sample_period = cc.perf_sample_period,
            )

        if cc.enable_llc:
            b.attach_perf_event(
                ev_type   = PerfType.HARDWARE,
                ev_config = PerfHWConfig.CACHE_MISSES,
                fn_name   = "handle_pmu_sample",
                sample_period = cc.perf_sample_period,
            )

        if cc.enable_mem_bw:
            # Intel-specific raw event; gracefully skip if not available
            try:
                b.attach_perf_event(
                    ev_type   = PerfType.RAW,
                    ev_config = 0x60D1,     # MEM_LOAD_RETIRED.L3_MISS
                    fn_name   = "handle_pmu_sample",
                    sample_period = cc.perf_sample_period,
                )
            except Exception as e:
                log.warning("mem_bw raw PMU unavailable", error=str(e))

    def _attach_tracepoints(self) -> None:
        b = self._bpf
        try:
            b.attach_tracepoint(tp="migrate:mm_migrate_pages",
                                fn_name="trace_numa_migration")
        except Exception as e:
            log.warning("NUMA migration tracepoint unavailable", error=str(e))

        try:
            b.attach_tracepoint(tp="vmscan:mm_vmscan_direct_reclaim_begin",
                                fn_name="trace_direct_reclaim")
        except Exception as e:
            log.warning("direct_reclaim tracepoint unavailable", error=str(e))

        try:
            b.attach_kprobe(event="__x64_sys_futex",
                            fn_name="trace_barrier_enter")
        except Exception as e:
            log.warning("futex kprobe unavailable", error=str(e))

    def _handle_event(self, cpu, data, size) -> None:
        ev = ctypes.cast(data, ctypes.POINTER(CounterEventC)).contents
        tenant_id = self._resolver.resolve(ev.cgroup_id)
        resource  = ResourceType(ev.resource_type) if ev.resource_type < 7 \
                    else ResourceType.LLC

        self._agg.ingest(
            tenant_id = tenant_id,
            resource  = resource,
            value     = ev.counter_value,
            ts_ns     = ev.timestamp_ns,
        )
        self._stats["events_received"] += 1

    def run(self) -> None:
        self._running = True
        self._bpf["ring_events"].open_ring_buffer(self._handle_event)

        poll_ms = self._cfg.collector.poll_timeout_ms
        while self._running:
            self._bpf.ring_buffer_poll(timeout=poll_ms)
            self._update_cgroup_map()

        # Drain residual
        self._bpf.ring_buffer_poll(timeout=500)

    def _update_cgroup_map(self) -> None:
        """
        Keep the BPF cgroup_id → tenant_meta map fresh.

        Walks the cgroup resolver's inode map and writes a tenant_meta
        struct into the BPF hash map for each known (cgroup_id, tenant_id)
        pair. The BPF programs read this map at probe time to enrich events
        with tenant identity and workload class.

        Called every poll cycle. The cgroup resolver has its own TTL so
        the underlying inode walk only happens every 10 seconds.
        """
        if self._bpf is None:
            return

        self._resolver._refresh_inode_map()
        cgroup_map = self._bpf["cgroup_map"]

        for cgroup_id, tenant_id in self._resolver._inode_map.items():
            # Build a ctypes struct matching struct tenant_meta in collector.h
            # Fields: cgroup_id(u64), primary_resource(u8), workload_class(u8),
            #         tenant_idx(u16), tenant_name(char[24])
            class TenantMetaC(ctypes.Structure):
                _pack_ = 1
                _fields_ = [
                    ("cgroup_id",        ctypes.c_uint64),
                    ("primary_resource", ctypes.c_uint8),
                    ("workload_class",   ctypes.c_uint8),
                    ("tenant_idx",       ctypes.c_uint16),
                    ("tenant_name",      ctypes.c_char * 24),
                ]

            meta = TenantMetaC()
            meta.cgroup_id        = cgroup_id
            meta.primary_resource = 0   # LLC = 0 (default; scheduler can override)
            meta.workload_class   = 5   # UNKNOWN = 5
            meta.tenant_idx       = cgroup_id % self._cfg.collector.max_tenants
            meta.tenant_name      = tenant_id[:23].encode("ascii", errors="replace")

            key = ctypes.c_uint64(cgroup_id)
            try:
                cgroup_map[key] = meta
            except Exception:
                pass   # Map may be full; non-fatal

    def stop(self) -> None:
        self._running = False

    @property
    def stats(self) -> dict:
        return dict(self._stats)


# ---------------------------------------------------------------------------
# Fallback /proc collector (no BPF required)
# ---------------------------------------------------------------------------

class FallbackCollector:
    """
    Polls /proc/<pid>/status and /proc/<pid>/schedstat for basic per-process
    metrics. Lower accuracy than BPF but works without root or BPF support.
    """

    def __init__(self, cfg: Config, aggregator: WindowAggregator,
                 cgroup_resolver: CgroupResolver) -> None:
        self._cfg      = cfg
        self._agg      = aggregator
        self._resolver = cgroup_resolver
        self._running  = False
        self._prev: dict[int, dict] = {}

    def run(self) -> None:
        self._running = True
        interval_s = self._cfg.collector.fallback_proc_interval_ms / 1000.0
        log.warning("Running in fallback /proc mode — accuracy reduced")

        while self._running:
            self._poll_proc()
            time.sleep(interval_s)

    def _poll_proc(self) -> None:
        now_ns = monotonic_ns()
        for pid_dir in Path("/proc").iterdir():
            if not pid_dir.name.isdigit():
                continue
            pid = int(pid_dir.name)
            try:
                self._sample_pid(pid, now_ns)
            except (FileNotFoundError, PermissionError):
                pass

    def _sample_pid(self, pid: int, now_ns: int) -> None:
        # Read cgroup membership
        cg_file = Path(f"/proc/{pid}/cgroup")
        cgroup_path = ""
        for line in cg_file.read_text().splitlines():
            if "::/" in line:
                cgroup_path = line.split("::/", 1)[1].strip()
                break

        tenant_id = cgroup_path.split("/")[0] if cgroup_path else f"pid:{pid}"

        # Read schedstat: [cpu_time_ns, wait_time_ns, timeslices]
        sched_text = Path(f"/proc/{pid}/schedstat").read_text().split()
        if len(sched_text) < 1:
            return
        cpu_ns = int(sched_text[0])

        prev_cpu = self._prev.get(pid, {}).get("cpu_ns", cpu_ns)
        delta_cpu_ns = max(0, cpu_ns - prev_cpu)
        self._prev.setdefault(pid, {})["cpu_ns"] = cpu_ns

        if delta_cpu_ns > 0:
            # Proxy IPC: active CPU time as instruction proxy
            self._agg.ingest(
                tenant_id = tenant_id,
                resource  = ResourceType.COMPUTE_IPC,
                value     = delta_cpu_ns // 1000,   # rough proxy
                ts_ns     = now_ns,
            )

    def stop(self) -> None:
        self._running = False


# ---------------------------------------------------------------------------
# Output socket server
# ---------------------------------------------------------------------------

class SocketServer:
    """
    Accepts connections on a Unix socket and streams serialized TenantWindow
    records to connected consumers (Phase 2 attribution engine).
    """

    def __init__(self, path: str) -> None:
        self._path    = path
        self._clients: list[socket.socket] = []
        self._lock    = threading.Lock()
        self._server: Optional[socket.socket] = None
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if os.path.exists(self._path):
            os.unlink(self._path)
        self._server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._server.bind(self._path)
        self._server.listen(8)
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()
        log.info("Collector socket listening", path=self._path)

    def _accept_loop(self) -> None:
        while True:
            try:
                conn, _ = self._server.accept()
                with self._lock:
                    self._clients.append(conn)
                log.info("Consumer connected", total_clients=len(self._clients))
            except OSError:
                break

    def emit(self, window: TenantWindow) -> None:
        data = pickle.dumps(window)
        header = len(data).to_bytes(4, "big")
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
        if self._server:
            self._server.close()
        with self._lock:
            for c in self._clients:
                c.close()
            self._clients.clear()


# ---------------------------------------------------------------------------
# Daemon entry point
# ---------------------------------------------------------------------------

class CollectorDaemon:

    def __init__(self, cfg: Config, dry_run: bool = False) -> None:
        self._cfg     = cfg
        self._dry_run = dry_run
        self._server  = None if dry_run else SocketServer(cfg.collector.output_socket)
        self._resolver = CgroupResolver()
        self._stats   = defaultdict(int)

    def _on_window(self, window: TenantWindow) -> None:
        self._stats["windows_emitted"] += 1
        if self._dry_run:
            print(f"[WINDOW] tenant={window.tenant_id:20s} "
                  f"ipc={window.ipc:.3f}  llc_miss={window.llc_miss_rate:.3f}  "
                  f"mem_bw={window.mem_bw_bytes // 1024}KB  "
                  f"dur={window.duration_ms:.1f}ms")
        else:
            self._server.emit(window)

    def run(self) -> None:
        cfg = self._cfg
        window_ns = cfg.collector.window_ms * 1_000_000

        aggregator = WindowAggregator(
            window_ns = window_ns,
            node_id   = cfg.node_id,
            on_window = self._on_window,
        )

        if not self._dry_run and self._server:
            self._server.start()

        # Choose collector backend
        if HAS_BCC and os.geteuid() == 0:
            collector = BPFCollector(cfg, aggregator, self._resolver)
            try:
                collector.load()
            except Exception as e:
                log.warning("BPF load failed, falling back to /proc",
                            error=str(e))
                collector = FallbackCollector(cfg, aggregator, self._resolver)
        else:
            log.warning("Using /proc fallback (no BCC or not root)")
            collector = FallbackCollector(cfg, aggregator, self._resolver)

        def _shutdown(sig, frame):
            log.info("Shutdown signal received")
            collector.stop()
            aggregator.flush_all()
            if self._server:
                self._server.stop()
            log.info("Collector stopped", **self._stats)
            sys.exit(0)

        signal.signal(signal.SIGINT, _shutdown)
        signal.signal(signal.SIGTERM, _shutdown)

        # Stats thread
        def _stats_printer():
            while True:
                time.sleep(10)
                log.info("Collector stats", **dict(self._stats))
        threading.Thread(target=_stats_printer, daemon=True).start()

        log.info("Collector daemon starting",
                 node_id=cfg.node_id,
                 window_ms=cfg.collector.window_ms,
                 backend="bpf" if isinstance(collector, BPFCollector) else "proc")

        collector.run()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="LANCE — eBPF collector daemon"
    )
    parser.add_argument("--config",  type=str, default=None)
    parser.add_argument("--dry-run", action="store_true",
                        help="Print windows to stdout, do not open socket")
    parser.add_argument("--node-id", type=int, default=None)
    args = parser.parse_args()

    if args.config:
        cfg = Config.from_file(args.config)
    else:
        cfg = Config()

    if args.node_id is not None:
        cfg.node_id = args.node_id

    daemon = CollectorDaemon(cfg, dry_run=args.dry_run)
    daemon.run()


if __name__ == "__main__":
    main()
