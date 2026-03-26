#!/usr/bin/env bash
# scripts/setup_env.sh
# ---------------------
# Install Python dependencies, check kernel version, verify BPF availability,
# and validate Intel RDT (resctrl) support.
#
# Usage:
#   bash scripts/setup_env.sh
#   bash scripts/setup_env.sh --no-bcc    # skip BCC install (CI/doc builds)

set -euo pipefail

RED='\033[0;31m'
GRN='\033[0;32m'
YLW='\033[1;33m'
NC='\033[0m'

ok()   { echo -e "${GRN}[OK]${NC}  $*"; }
warn() { echo -e "${YLW}[WARN]${NC} $*"; }
fail() { echo -e "${RED}[FAIL]${NC} $*"; }

NO_BCC=0
for arg in "$@"; do [[ "$arg" == "--no-bcc" ]] && NO_BCC=1; done

echo ""
echo "========================================================"
echo "  LANCE — Environment Setup"
echo "========================================================"

# ── Kernel version check ──────────────────────────────────────────────────

KERNEL=$(uname -r)
KERNEL_MAJOR=$(echo "$KERNEL" | cut -d. -f1)
KERNEL_MINOR=$(echo "$KERNEL" | cut -d. -f2)

echo ""
echo "── Kernel ────────────────────────────────────────────────"
if [[ $KERNEL_MAJOR -gt 5 ]] || ([[ $KERNEL_MAJOR -eq 5 ]] && [[ $KERNEL_MINOR -ge 15 ]]); then
    ok "Kernel $KERNEL >= 5.15 (BPF ring buffer stable API)"
else
    warn "Kernel $KERNEL < 5.15 — BPF ring buffer may be unstable. Collector will use /proc fallback."
fi

# ── Python version ────────────────────────────────────────────────────────

echo ""
echo "── Python ────────────────────────────────────────────────"
PYTHON=$(python3 --version 2>&1 | cut -d' ' -f2)
PYTHON_MAJOR=$(echo "$PYTHON" | cut -d. -f1)
PYTHON_MINOR=$(echo "$PYTHON" | cut -d. -f2)
if [[ $PYTHON_MAJOR -ge 3 ]] && [[ $PYTHON_MINOR -ge 10 ]]; then
    ok "Python $PYTHON >= 3.10"
else
    fail "Python $PYTHON < 3.10 — requires 3.10+ for dataclass slots and tomllib"
    exit 1
fi

# ── Python package installation ───────────────────────────────────────────

echo ""
echo "── Python packages ───────────────────────────────────────"
PACKAGES="numpy scipy pandas psutil structlog"
[[ $NO_BCC -eq 0 ]] && PACKAGES="$PACKAGES bcc"

# Attempt install; warn but don't fail if individual packages miss
python3 -m pip install --quiet $PACKAGES 2>/dev/null && \
    ok "Core packages installed: $PACKAGES" || \
    warn "Some packages failed — check pip output manually"

# Kafka is optional (required only for Phase 3 multi-node)
python3 -m pip install --quiet confluent-kafka 2>/dev/null && \
    ok "confluent-kafka installed (Phase 3 multi-node)" || \
    warn "confluent-kafka not available — Phase 3 will run in single-node simulation mode"

# ── BPF / BTF check ──────────────────────────────────────────────────────

echo ""
echo "── BPF / BTF ─────────────────────────────────────────────"
if [[ -f /sys/kernel/btf/vmlinux ]]; then
    ok "BTF (BPF Type Format) available — CO-RE programs supported"
else
    warn "BTF not available (/sys/kernel/btf/vmlinux missing) — BCC fallback to /proc"
fi

if [[ -f /proc/sys/kernel/perf_event_paranoid ]]; then
    PARANOIA=$(cat /proc/sys/kernel/perf_event_paranoid)
    if [[ $PARANOIA -le 1 ]]; then
        ok "perf_event_paranoid=$PARANOIA — kernel events accessible"
    else
        warn "perf_event_paranoid=$PARANOIA — set to 0 or 1 for full PMU access:"
        warn "  sudo sysctl kernel.perf_event_paranoid=1"
    fi
fi

# ── Intel RDT / resctrl ───────────────────────────────────────────────────

echo ""
echo "── Intel RDT (resctrl) ───────────────────────────────────"
if [[ -d /sys/fs/resctrl ]]; then
    ok "resctrl filesystem mounted"
    [[ -d /sys/fs/resctrl/info/L3  ]] && ok "  CAT (Cache Allocation Technology) available"
    [[ -d /sys/fs/resctrl/info/MB  ]] && ok "  MBA (Memory Bandwidth Allocation) available"
    [[ -d /sys/fs/resctrl/info/L3_MON ]] && ok "  CMT (Cache Monitoring Technology) available"
else
    warn "resctrl not mounted — enforcement will be disabled or use NUMA rebind fallback"
    warn "To enable: sudo mount -t resctrl resctrl /sys/fs/resctrl"
fi

# ── NUMA topology ─────────────────────────────────────────────────────────

echo ""
echo "── NUMA topology ─────────────────────────────────────────"
if [[ -d /sys/devices/system/node ]]; then
    NODES=$(ls /sys/devices/system/node | grep -c "^node" || true)
    ok "$NODES NUMA node(s) detected"
    if [[ $NODES -gt 1 ]]; then
        ok "Multi-NUMA topology — NUMA rebind enforcement available"
    else
        warn "Single-NUMA system — NUMA rebind enforcement unavailable (use CAT/MBA)"
    fi
fi

# ── InfiniBand / HCA ──────────────────────────────────────────────────────

echo ""
echo "── InfiniBand / HCA ──────────────────────────────────────"
if [[ -d /sys/class/infiniband ]]; then
    HCAs=$(ls /sys/class/infiniband 2>/dev/null | wc -l)
    if [[ $HCAs -gt 0 ]]; then
        ok "$HCAs HCA(s) detected — fabric telemetry available"
        ls /sys/class/infiniband
    else
        warn "No HCAs found — fabric telemetry disabled"
    fi
else
    warn "/sys/class/infiniband not found — Phase 3 fabric collector will be skipped"
fi

# ── Toolchain check ───────────────────────────────────────────────────────

echo ""
echo "── Toolchain ─────────────────────────────────────────────"
command -v clang >/dev/null 2>&1 && ok "clang available ($(clang --version | head -1))" || \
    warn "clang not found — required for BPF CO-RE compilation"
command -v perf  >/dev/null 2>&1 && ok "perf available" || \
    warn "perf not found — install linux-perf package"
command -v mpirun >/dev/null 2>&1 && ok "mpirun available" || \
    warn "mpirun not found — Phase 5 workload driver will use synthetic results"

# ── cgroup v2 ─────────────────────────────────────────────────────────────

echo ""
echo "── cgroup v2 ─────────────────────────────────────────────"
if grep -q "cgroup2" /proc/mounts 2>/dev/null; then
    ok "cgroup v2 mounted"
    CGROUP_ROOT=$(grep cgroup2 /proc/mounts | head -1 | cut -d' ' -f2)
    ok "  Mount point: $CGROUP_ROOT"
    # Create HPC subtree
    if [[ -d "$CGROUP_ROOT" ]] && [[ $EUID -eq 0 ]]; then
        mkdir -p "$CGROUP_ROOT/hpc"
        echo "+cpu +memory" > "$CGROUP_ROOT/cgroup.subtree_control" 2>/dev/null || true
        ok "  HPC cgroup subtree initialized: $CGROUP_ROOT/hpc"
    fi
else
    warn "cgroup v2 not found — tenant identity tagging may be limited"
fi

# ── Run quick smoke test ──────────────────────────────────────────────────

echo ""
echo "── Smoke tests ───────────────────────────────────────────"
cd "$(dirname "$0")/.."
python3 -c "from common.config import Config; Config(); print('Config OK')" && \
    ok "Config import" || fail "Config import failed"
python3 -c "from common.models import TenantWindow; print('Models OK')" && \
    ok "Models import" || fail "Models import failed"
python3 -c "from phase2.degradation_detector import DegradationDetector; print('Detector OK')" && \
    ok "DegradationDetector import" || fail "DegradationDetector import failed"
python3 -c "from phase2.causal_scorer import CausalScorer; print('Scorer OK')" && \
    ok "CausalScorer import" || fail "CausalScorer import failed"

echo ""
echo "Setup complete. Run tests with:"
echo "  python3 tests/test_degradation_detector.py"
echo "  python3 tests/test_causal_scorer.py"
echo "  python3 tests/test_resctrl_controller.py"
echo "  python3 tests/test_aggregator.py"
echo ""
echo "Start collector (requires root):"
echo "  sudo python3 phase1/collector_daemon.py --dry-run"
echo ""
echo "Run attribution engine:"
echo "  python3 phase2/attribution_engine.py --dry-run"
echo ""
