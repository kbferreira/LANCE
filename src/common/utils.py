"""
common/utils.py
---------------
Shared utilities: structured logging, cgroup identity resolution,
time helpers, and the ring buffer reader abstraction.
"""

from __future__ import annotations
import os, re, time, socket, struct, logging
from pathlib import Path
from typing import Optional, Generator
from collections import defaultdict
try:
    import structlog as _structlog
    HAS_STRUCTLOG = True
except ImportError:
    HAS_STRUCTLOG = False


# ---------------------------------------------------------------------------
# Structured logging (structlog if available, stdlib fallback)
# ---------------------------------------------------------------------------

class _SimpleLogger:
    """Minimal structured-logging-compatible logger using stdlib."""
    def __init__(self, name: str = "lance") -> None:
        self._log = logging.getLogger(name)

    def _format(self, msg, **kw):
        if kw:
            kw_str = "  ".join(f"{k}={v}" for k, v in kw.items())
            return f"{msg}  {kw_str}"
        return msg

    def info(self, msg, **kw):    self._log.info(self._format(msg, **kw))
    def debug(self, msg, **kw):   self._log.debug(self._format(msg, **kw))
    def warning(self, msg, **kw): self._log.warning(self._format(msg, **kw))
    def error(self, msg, **kw):   self._log.error(self._format(msg, **kw))
    def bind(self, **kw):         return self


def setup_logging(level: str = "INFO"):
    logging.basicConfig(
        format="%(asctime)s %(levelname)-8s %(message)s",
        level=getattr(logging, level.upper(), logging.INFO),
    )
    if HAS_STRUCTLOG:
        _structlog.configure(
            processors=[
                _structlog.stdlib.add_log_level,
                _structlog.processors.TimeStamper(fmt="iso"),
                _structlog.dev.ConsoleRenderer(),
            ],
            wrapper_class=_structlog.BoundLogger,
            logger_factory=_structlog.stdlib.LoggerFactory(),
        )
        return _structlog.get_logger()
    return _SimpleLogger()


log = setup_logging()


# ---------------------------------------------------------------------------
# Cgroup identity resolution
# ---------------------------------------------------------------------------

class CgroupResolver:
    """
    Resolves cgroup_id (from bpf_get_current_cgroup_id) to a human-readable
    tenant identifier.

    Strategy:
      1. Walk /sys/fs/cgroup looking for inode numbers matching cgroup_id.
      2. Extract tenant from the path convention:
         /sys/fs/cgroup/hpc/<tenant_id>/...
      3. Cache results with a TTL to avoid re-walking on every sample.
    """

    CGROUP_ROOT    = Path("/sys/fs/cgroup")
    HPC_SUBTREE    = Path("/sys/fs/cgroup/hpc")
    CACHE_TTL_S    = 5.0

    def __init__(self) -> None:
        self._cache: dict[int, str] = {}           # cgroup_id → tenant_id
        self._cache_ts: dict[int, float] = {}
        self._inode_map: dict[int, str] = {}       # inode → tenant_id
        self._inode_map_ts: float = 0.0
        self._inode_ttl: float = 10.0

    def _refresh_inode_map(self) -> None:
        now = time.monotonic()
        if now - self._inode_map_ts < self._inode_ttl:
            return
        new_map: dict[int, str] = {}
        root = self.HPC_SUBTREE if self.HPC_SUBTREE.exists() else self.CGROUP_ROOT
        try:
            for entry in root.rglob("cgroup.controllers"):
                cg_dir = entry.parent
                try:
                    inode = cg_dir.stat().st_ino
                    # Convention: second path component after /hpc/ is tenant_id
                    parts = cg_dir.parts
                    hpc_idx = next((i for i, p in enumerate(parts) if p == "hpc"), None)
                    if hpc_idx is not None and hpc_idx + 1 < len(parts):
                        tenant_id = parts[hpc_idx + 1]
                    else:
                        tenant_id = cg_dir.name
                    new_map[inode] = tenant_id
                except (PermissionError, FileNotFoundError):
                    pass
        except (PermissionError, FileNotFoundError):
            pass
        self._inode_map = new_map
        self._inode_map_ts = now

    def resolve(self, cgroup_id: int) -> str:
        """Resolve a BPF cgroup_id to a human-readable tenant identifier, using a TTL cache."""
        now = time.monotonic()
        cached_ts = self._cache_ts.get(cgroup_id, 0.0)
        if now - cached_ts < self.CACHE_TTL_S and cgroup_id in self._cache:
            return self._cache[cgroup_id]

        self._refresh_inode_map()
        tenant = self._inode_map.get(cgroup_id, f"unknown:{cgroup_id}")
        self._cache[cgroup_id] = tenant
        self._cache_ts[cgroup_id] = now
        return tenant

    def list_tenants(self) -> list[str]:
        """Return all currently known tenant IDs from the cgroup hierarchy."""
        self._refresh_inode_map()
        return list(set(self._inode_map.values()))


# ---------------------------------------------------------------------------
# CPU topology helpers
# ---------------------------------------------------------------------------

def get_online_cpus() -> list[int]:
    """Return list of online logical CPU indices."""
    try:
        text = Path("/sys/devices/system/cpu/online").read_text().strip()
        return _parse_cpu_range(text)
    except FileNotFoundError:
        import psutil
        return list(range(psutil.cpu_count(logical=True)))


def get_numa_topology() -> dict[int, list[int]]:
    """Return {numa_node: [cpu_ids]} mapping."""
    topo: dict[int, list[int]] = defaultdict(list)
    node_dir = Path("/sys/devices/system/node")
    if not node_dir.exists():
        return {0: get_online_cpus()}
    for node_path in sorted(node_dir.glob("node*")):
        try:
            node_id = int(node_path.name[4:])
            cpu_list_text = (node_path / "cpulist").read_text().strip()
            topo[node_id] = _parse_cpu_range(cpu_list_text)
        except (ValueError, FileNotFoundError):
            pass
    return dict(topo)


def _parse_cpu_range(text: str) -> list[int]:
    """Parse kernel cpu range notation: '0-3,5,7-9' → [0,1,2,3,5,7,8,9]."""
    cpus = []
    for part in text.split(","):
        part = part.strip()
        if "-" in part:
            lo, hi = part.split("-")
            cpus.extend(range(int(lo), int(hi) + 1))
        elif part:
            cpus.append(int(part))
    return cpus


# ---------------------------------------------------------------------------
# PMU availability check
# ---------------------------------------------------------------------------

def check_pmu_available() -> dict[str, bool]:
    """
    Check which performance monitoring capabilities are available.
    Returns a dict of feature → available.
    """
    features = {}

    # Basic perf_event_open
    try:
        import ctypes
        # Try to open a dummy perf event
        features["perf_event_open"] = os.path.exists("/proc/sys/kernel/perf_event_paranoid")
    except Exception:
        features["perf_event_open"] = False

    # Paranoia level
    try:
        paranoia = int(Path("/proc/sys/kernel/perf_event_paranoid").read_text().strip())
        features["paranoia_level"] = paranoia
        features["kernel_events_allowed"] = paranoia <= 1
    except FileNotFoundError:
        features["paranoia_level"] = 3
        features["kernel_events_allowed"] = False

    # Intel RDT / resctrl
    features["resctrl"] = Path("/sys/fs/resctrl").exists()
    features["resctrl_cat"] = Path("/sys/fs/resctrl/info/L3").exists()
    features["resctrl_mba"] = Path("/sys/fs/resctrl/info/MB").exists()

    # BPF
    features["bpf"] = Path("/sys/kernel/btf/vmlinux").exists()

    # NUMA
    features["numa"] = Path("/sys/devices/system/node").exists()
    numa_topo = get_numa_topology()
    features["numa_nodes"] = len(numa_topo)

    return features


# ---------------------------------------------------------------------------
# Monotonic clock helpers
# ---------------------------------------------------------------------------

def monotonic_ns() -> int:
    return time.monotonic_ns()


def ns_to_ms(ns: int) -> float:
    return ns / 1_000_000.0


def align_to_window(ts_ns: int, window_ns: int) -> int:
    """Floor-align a nanosecond timestamp to the nearest window boundary."""
    return (ts_ns // window_ns) * window_ns


# ---------------------------------------------------------------------------
# Unix socket helpers for inter-process streams
# ---------------------------------------------------------------------------

def send_record(sock: socket.socket, data: bytes) -> None:
    """Length-prefixed send: 4-byte big-endian length + data."""
    header = struct.pack(">I", len(data))
    sock.sendall(header + data)


def recv_record(sock: socket.socket) -> Optional[bytes]:
    """Length-prefixed recv. Returns None on EOF."""
    header = _recv_exactly(sock, 4)
    if header is None:
        return None
    (length,) = struct.unpack(">I", header)
    return _recv_exactly(sock, length)


def _recv_exactly(sock: socket.socket, n: int) -> Optional[bytes]:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


def record_stream(sock_path: str) -> Generator[bytes, None, None]:
    """Generator that connects to a Unix socket and yields raw records."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.connect(sock_path)
        while True:
            data = recv_record(s)
            if data is None:
                break
            yield data
