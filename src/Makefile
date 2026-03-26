# Makefile — HPC Interference Attribution System
# -----------------------------------------------
# Standard targets:
#   make test         — run full Python test suite
#   make test-fast    — run unit tests only (skip integration)
#   make sweep        — run sensitivity sweep (sigma parameter)
#   make sweep-full   — run all sensitivity sweeps (slow)
#   make bpf          — compile eBPF kernel programs
#   make gap-analysis — run Phase 0 gap analysis against current system
#   make setup        — install Python deps and check environment
#   make clean        — remove compiled artifacts
#   make lint         — run pyflakes on all Python source

PYTHON   ?= python3
CLANG    ?= clang
BPF_SRC   = phase1/bpf/collector.bpf.c
BPF_OBJ   = phase1/bpf/collector.bpf.o
ARCH     ?= x86

# ── Default ───────────────────────────────────────────────────────────────
.PHONY: all
all: test

# ── Testing ───────────────────────────────────────────────────────────────

UNIT_TESTS = \
	tests/test_degradation_detector.py \
	tests/test_causal_scorer.py \
	tests/test_false_attr_filter.py \
	tests/test_resctrl_controller.py \
	tests/test_aggregator.py \
	tests/test_pmu_config.py \
	tests/test_attribution_engine.py

INTEGRATION_TESTS = \
	tests/test_integration_pipeline.py

ALL_TESTS = $(UNIT_TESTS) $(INTEGRATION_TESTS)

.PHONY: test
test:
	@echo "Running full test suite..."
	@passed=0; failed=0; \
	for suite in $(ALL_TESTS); do \
		result=$$($(PYTHON) $$suite 2>&1 | tail -1); \
		n=$$(echo "$$result" | grep -oP '^\d+'); \
		total=$$(echo "$$result" | grep -oP '\d+(?= tests)'); \
		f=$$(($$total - $$n)); \
		passed=$$(($$passed + $$n)); \
		failed=$$(($$failed + $$f)); \
		status=$$( [ $$f -eq 0 ] && echo "PASS" || echo "FAIL" ); \
		printf "  [%-4s]  %-50s  %s\n" "$$status" "$$suite" "$$result"; \
	done; \
	echo ""; \
	echo "  TOTAL: $$passed/$$(($$passed + $$failed)) tests passed"; \
	[ $$failed -eq 0 ]

.PHONY: test-fast
test-fast:
	@echo "Running unit tests (fast)..."
	@for suite in $(UNIT_TESTS); do \
		$(PYTHON) $$suite 2>&1 | tail -1; \
	done

.PHONY: test-integration
test-integration:
	@echo "Running integration tests..."
	@$(PYTHON) tests/test_integration_pipeline.py

# ── Sensitivity sweep ─────────────────────────────────────────────────────

.PHONY: sweep
sweep:
	@echo "Running sensitivity sweep (sigma parameter, 10 trials)..."
	$(PYTHON) phase5/sensitivity_sweep.py --param sigma --n-trials 10

.PHONY: sweep-full
sweep-full:
	@echo "Running full sensitivity sweep (all parameters, 20 trials)..."
	$(PYTHON) phase5/sensitivity_sweep.py --param all --n-trials 20 \
		--output /tmp/sensitivity_sweep_results.json
	@echo "Results: /tmp/sensitivity_sweep_results.json"

# ── Phase 0 gap analysis ──────────────────────────────────────────────────

.PHONY: gap-analysis
gap-analysis:
	$(PYTHON) phase0/gap_analysis.py --output /tmp/gap_analysis.json
	@echo "Gap analysis written to /tmp/gap_analysis.json"

# ── Phase 0 transport benchmark ───────────────────────────────────────────

.PHONY: benchmark-transport
benchmark-transport:
	@echo "Note: requires root for BPF. Runs in simulation mode without root."
	$(PYTHON) phase0/benchmark_transport.py --sweep \
		--output /tmp/transport_benchmark.json

# ── BPF compilation ───────────────────────────────────────────────────────

.PHONY: bpf
bpf: $(BPF_OBJ)

$(BPF_OBJ): $(BPF_SRC) phase1/bpf/collector.h
	@echo "Compiling eBPF program..."
	$(CLANG) -O2 -g -target bpf \
		-D__TARGET_ARCH_$(ARCH) \
		-I/usr/include/bpf \
		-I/usr/include/$$(uname -m)-linux-gnu \
		-c $(BPF_SRC) -o $(BPF_OBJ)
	@echo "Built: $(BPF_OBJ)"

.PHONY: bpf-check
bpf-check:
	@echo "Checking BPF toolchain..."
	@$(CLANG) --version | head -1
	@bpftool version 2>/dev/null | head -1 || echo "  bpftool not found (optional)"
	@[ -f /sys/kernel/btf/vmlinux ] && echo "  BTF: available" || echo "  BTF: NOT available"
	@[ -f /proc/sys/kernel/perf_event_paranoid ] && \
		echo "  perf_event_paranoid: $$(cat /proc/sys/kernel/perf_event_paranoid)" || \
		echo "  perf_event_paranoid: not found"

# ── Environment setup ─────────────────────────────────────────────────────

.PHONY: setup
setup:
	bash scripts/setup_env.sh

.PHONY: setup-no-bcc
setup-no-bcc:
	bash scripts/setup_env.sh --no-bcc

# ── Experiment runner ─────────────────────────────────────────────────────

.PHONY: experiment-baseline
experiment-baseline:
	@echo "Running baseline experiment (no interference)..."
	bash scripts/run_experiment.sh --workload hpcg --skip-enforced

.PHONY: experiment-full
experiment-full:
	@echo "Running full experiment (baseline + colocated + enforced)..."
	bash scripts/run_experiment.sh --workload hpcg

# ── Collector + engine (dev mode) ─────────────────────────────────────────

.PHONY: run-collector
run-collector:
	@echo "Starting collector daemon (dry-run, no BPF writes)..."
	$(PYTHON) phase1/collector_daemon.py --dry-run

.PHONY: run-engine
run-engine:
	@echo "Starting attribution engine (dry-run)..."
	$(PYTHON) phase2/attribution_engine.py --dry-run

.PHONY: run-enforcement
run-enforcement:
	@echo "Starting enforcement loop (dry-run)..."
	$(PYTHON) phase4/enforcement_loop.py --dry-run

# ── Code quality ──────────────────────────────────────────────────────────

.PHONY: lint
lint:
	@echo "Running pyflakes..."
	@find . -name "*.py" -not -path "./__pycache__/*" | \
		xargs $(PYTHON) -m pyflakes 2>&1 | \
		grep -v "^$$" | \
		grep -v "redefinition of unused" || true

.PHONY: typecheck
typecheck:
	@echo "Running basic import checks..."
	@for mod in common.config common.models common.utils \
		phase2.degradation_detector phase2.causal_scorer \
		phase2.false_attr_filter phase4.resctrl_controller \
		phase4.numa_rebinder phase4.enforcement_loop; do \
		$(PYTHON) -c "import $$mod; print('  OK  $$mod')" 2>&1; \
	done

# ── Docs ──────────────────────────────────────────────────────────────────

.PHONY: docs
docs:
	@echo "Documentation:"
	@echo "  docs/architecture.md  — system architecture and data flow"
	@echo "  docs/counter_sets.md  — PMU counter reference"
	@echo "  config.toml           — annotated configuration reference"
	@echo "  README.md             — project overview"

# ── Clean ─────────────────────────────────────────────────────────────────

.PHONY: clean
clean:
	find . -name "*.pyc" -delete
	find . -name "__pycache__" -type d -exec rm -rf {} + 2>/dev/null || true
	rm -f $(BPF_OBJ)
	rm -f /tmp/hpc_attr_collector.sock /tmp/hpc_attr_engine.sock
	@echo "Clean complete."
