#!/usr/bin/env bash
# scripts/run_experiment.sh
# --------------------------
# End-to-end experiment runner for Phase 5 evaluation.
#
# Runs all three scenarios (baseline, colocated, enforced) and produces
# a comparison report showing attribution accuracy, latency, and overhead.
#
# Usage:
#   sudo bash scripts/run_experiment.sh
#   sudo bash scripts/run_experiment.sh --workload ior --duration 120
#   sudo bash scripts/run_experiment.sh --skip-enforced   # skip Phase 4 loop
#   sudo bash scripts/run_experiment.sh --dry-run         # no actual BPF writes

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_DIR="$(dirname "$SCRIPT_DIR")"
RESULTS_DIR="/tmp/lance_results_$(date +%Y%m%d_%H%M%S)"

# Defaults
WORKLOAD="hpcg"
DURATION=60
SKIP_ENFORCED=0
DRY_RUN=0

for arg in "$@"; do
    case "$arg" in
        --workload=*)     WORKLOAD="${arg#*=}" ;;
        --duration=*)     DURATION="${arg#*=}" ;;
        --skip-enforced)  SKIP_ENFORCED=1 ;;
        --dry-run)        DRY_RUN=1 ;;
    esac
done

mkdir -p "$RESULTS_DIR"
cd "$REPO_DIR"

echo ""
echo "========================================================"
echo "  LANCE — Experiment Runner"
echo "  Workload: $WORKLOAD   Duration: ${DURATION}s"
echo "  Results:  $RESULTS_DIR"
echo "========================================================"

# ── Step 1: Start collector daemon ───────────────────────────────────────

echo ""
echo "── [1/5] Starting collector daemon ──────────────────────"
COLLECTOR_LOG="$RESULTS_DIR/collector.log"
COLLECTOR_ARGS="--dry-run"
[[ $DRY_RUN -eq 0 ]] && COLLECTOR_ARGS=""

sudo python3 phase1/collector_daemon.py $COLLECTOR_ARGS \
    > "$COLLECTOR_LOG" 2>&1 &
COLLECTOR_PID=$!
echo "Collector PID: $COLLECTOR_PID"
sleep 2  # Let collector warm up

# ── Step 2: Start attribution engine ────────────────────────────────────

echo ""
echo "── [2/5] Starting attribution engine ────────────────────"
ATTR_LOG="$RESULTS_DIR/attribution_engine.log"
python3 phase2/attribution_engine.py \
    > "$ATTR_LOG" 2>&1 &
ATTR_PID=$!
echo "Attribution engine PID: $ATTR_PID"
sleep 1

# ── Step 3: Baseline scenario ────────────────────────────────────────────

echo ""
echo "── [3/5] Baseline scenario (no interference) ─────────────"
python3 phase5/workload_driver.py \
    --workload "$WORKLOAD" \
    --scenario baseline \
    --duration "$DURATION" \
    --output "$RESULTS_DIR/baseline.json"
echo "Baseline complete."

# ── Step 4: Colocated scenario (victim + aggressor) ──────────────────────

echo ""
echo "── [4/5] Colocated scenario (victim + LLC aggressor) ─────"

# Start attribution logger
python3 phase5/ground_truth.py \
    --resource llc \
    --intensity 0.7 \
    --duration "$DURATION" \
    --gt-log   "$RESULTS_DIR/gt.jsonl" \
    --attr-log "$RESULTS_DIR/attributions.jsonl" \
    &
GT_PID=$!

python3 phase5/workload_driver.py \
    --workload "$WORKLOAD" \
    --scenario colocated \
    --duration "$DURATION" \
    --output "$RESULTS_DIR/colocated.json"

wait $GT_PID 2>/dev/null || true
echo "Colocated scenario complete."

# ── Step 5: Enforced scenario (with enforcement loop) ────────────────────

if [[ $SKIP_ENFORCED -eq 0 ]]; then
    echo ""
    echo "── [5/5] Enforced scenario (attribution + enforcement) ───"
    ENFORCE_LOG="$RESULTS_DIR/enforcement.log"
    ENFORCE_ARGS="--dry-run"
    [[ $DRY_RUN -eq 0 ]] && ENFORCE_ARGS=""

    sudo python3 phase4/enforcement_loop.py $ENFORCE_ARGS \
        > "$ENFORCE_LOG" 2>&1 &
    ENFORCE_PID=$!
    echo "Enforcement loop PID: $ENFORCE_PID"
    sleep 1

    python3 phase5/workload_driver.py \
        --workload "$WORKLOAD" \
        --scenario enforced \
        --duration "$DURATION" \
        --output "$RESULTS_DIR/enforced.json"

    kill $ENFORCE_PID 2>/dev/null || true
    echo "Enforced scenario complete."
fi

# ── Cleanup daemon processes ─────────────────────────────────────────────

echo ""
echo "── Stopping daemons ──────────────────────────────────────"
kill $ATTR_PID      2>/dev/null || true
sudo kill $COLLECTOR_PID 2>/dev/null || true
sleep 1

# ── Generate evaluation report ───────────────────────────────────────────

echo ""
echo "── Generating evaluation report ──────────────────────────"
REPORT="$RESULTS_DIR/eval_report.json"

python3 phase5/evaluator.py \
    --gt-log   "$RESULTS_DIR/gt.jsonl" \
    --attr-log "$RESULTS_DIR/attributions.jsonl" \
    --output   "$REPORT"

echo ""
echo "========================================================"
echo "  Experiment complete."
echo "  Results directory: $RESULTS_DIR"
echo ""
echo "  Files:"
ls -lh "$RESULTS_DIR/"
echo "========================================================"
