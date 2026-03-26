# phase1/bpf/Makefile
# --------------------
# Compile collector.bpf.c → collector.bpf.o using clang with BPF target.
#
# Requirements:
#   clang >= 12       (for BPF CO-RE support)
#   libbpf-dev        (for bpf/bpf_helpers.h, bpf/bpf_core_read.h)
#   linux-headers     (for linux/ptrace.h, uapi/linux/bpf.h)
#
# Usage:
#   make              — compile collector.bpf.o
#   make verify       — run bpftool prog load to verify the program
#   make clean        — remove object file
#   make check-tools  — verify toolchain is installed

CLANG    ?= clang
BPFTOOL  ?= bpftool
ARCH     := $(shell uname -m | sed 's/x86_64/x86/' | sed 's/aarch64/arm64/')

# Kernel headers path — adjust for your distribution
KERNEL_HEADERS ?= /usr/include
LIBBPF_HEADERS ?= /usr/include/bpf

CFLAGS = \
	-O2 \
	-g \
	-target bpf \
	-D__TARGET_ARCH_$(ARCH) \
	-I$(LIBBPF_HEADERS) \
	-I$(KERNEL_HEADERS) \
	-I$(KERNEL_HEADERS)/$(shell uname -m)-linux-gnu \
	-Wall \
	-Wno-unused-value \
	-Wno-pointer-sign \
	-Wno-compare-distinct-pointer-types

SRC     = collector.bpf.c
OBJ     = collector.bpf.o
HEADER  = collector.h

.PHONY: all
all: $(OBJ)

$(OBJ): $(SRC) $(HEADER)
	@echo "[BPF]  Compiling $(SRC) → $(OBJ)"
	@echo "       arch=$(ARCH)  clang=$$($(CLANG) --version | head -1)"
	$(CLANG) $(CFLAGS) -c $(SRC) -o $(OBJ)
	@echo "[BPF]  OK: $(OBJ) ($$(wc -c < $(OBJ)) bytes)"

.PHONY: verify
verify: $(OBJ)
	@echo "[BPF]  Verifying with bpftool..."
	$(BPFTOOL) prog load $(OBJ) /sys/fs/bpf/hpc_attr_test \
		type perf_event 2>&1 || \
		echo "Note: verification requires root and mounted bpffs"
	@rm -f /sys/fs/bpf/hpc_attr_test

.PHONY: disasm
disasm: $(OBJ)
	@echo "[BPF]  Disassembling $(OBJ)..."
	$(BPFTOOL) prog dump xlated file $(OBJ) 2>/dev/null || \
		llvm-objdump -S $(OBJ) 2>/dev/null || \
		$(CLANG) -target bpf -O2 -S -o - $(SRC) 2>&1 | head -60

.PHONY: check-tools
check-tools:
	@echo "Checking BPF build toolchain:"
	@$(CLANG) --version 2>&1 | head -1 && echo "  clang: OK" || echo "  clang: MISSING"
	@[ -f $(LIBBPF_HEADERS)/bpf_helpers.h ] && \
		echo "  bpf_helpers.h: OK ($(LIBBPF_HEADERS))" || \
		echo "  bpf_helpers.h: MISSING (install libbpf-dev)"
	@[ -f $(KERNEL_HEADERS)/linux/bpf.h ] && \
		echo "  linux/bpf.h: OK" || \
		echo "  linux/bpf.h: MISSING (install linux-headers-$$(uname -r))"
	@[ -f /sys/kernel/btf/vmlinux ] && \
		echo "  vmlinux BTF: OK" || \
		echo "  vmlinux BTF: MISSING (kernel >= 5.4 with CONFIG_DEBUG_INFO_BTF)"
	@uname -r | awk -F. '{ if ($$1 > 5 || ($$1==5 && $$2>=15)) print "  kernel " $$0 ": OK (>= 5.15)"; \
		else print "  kernel " $$0 ": WARNING (< 5.15, ring buffer API may be unstable)" }'

.PHONY: clean
clean:
	rm -f $(OBJ)
	@echo "Removed $(OBJ)"

# Install target: copy .o to system BPF program directory
.PHONY: install
install: $(OBJ)
	install -D -m 0644 $(OBJ) /usr/lib/hpc_attr/$(OBJ)
	@echo "Installed to /usr/lib/hpc_attr/$(OBJ)"
