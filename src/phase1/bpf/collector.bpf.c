// phase1/bpf/collector.bpf.c
// ---------------------------
// eBPF programs for the Phase 1 instrumentation prototype.
//
// Compile with:
//   clang -O2 -g -target bpf -D__TARGET_ARCH_x86 \
//     -I/usr/include/bpf -I/usr/include/x86_64-linux-gnu \
//     -c collector.bpf.c -o collector.bpf.o
//
// Or use via Python/BCC which compiles at load time.
//
// Design:
//  - Attaches to perf_event_open hardware PMU events (per-CPU ring)
//  - Tags each sample with cgroup_id for tenant identity
//  - Forwards events through BPF ring buffer (lowest overhead at high rates)
//  - Falls back to perf event array for kernels < 5.8
//  - Tracepoint probes for NUMA migrations and memory reclaim events

#include "collector.h"
#include <linux/bpf.h>
#include <linux/ptrace.h>
#include <linux/perf_event.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_core_read.h>
#include <bpf/bpf_tracing.h>

// ---------------------------------------------------------------------------
// Maps
// ---------------------------------------------------------------------------

// Primary event output ring buffer (512 pages = 2 MB per CPU)
struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 512 * 4096);
} ring_events SEC(".maps");

// Cgroup → tenant metadata lookup (populated by userspace daemon)
struct {
    __uint(type,        BPF_MAP_TYPE_HASH);
    __uint(max_entries, MAX_TENANTS);
    __type(key,         __u64);           // cgroup_id
    __type(value,       struct tenant_meta);
} cgroup_map SEC(".maps");

// Per-CPU accumulator for IPC samples (instructions + cycles)
struct {
    __uint(type,        BPF_MAP_TYPE_PERCPU_ARRAY);
    __uint(max_entries, MAX_TENANTS);
    __type(key,         __u32);           // index = cgroup_id % MAX_TENANTS
    __type(value,       struct ipc_accum);
} ipc_accum_map SEC(".maps");

// Drop counter (updated in BPF when ringbuf reservation fails)
struct {
    __uint(type,        BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 1);
    __type(key,         __u32);
    __type(value,       __u64);
} drop_counter SEC(".maps");

// ---------------------------------------------------------------------------
// PMU sample handler — attached via perf_event_open to hardware counters
// One instance per counter type (LLC misses, memory BW, etc.)
// ---------------------------------------------------------------------------

SEC("perf_event")
int handle_pmu_sample(struct bpf_perf_event_data *ctx)
{
    __u64 cgroup_id = bpf_get_current_cgroup_id();
    __u32 cpu_id    = bpf_get_smp_processor_id();

    struct counter_event *ev = bpf_ringbuf_reserve(&ring_events, sizeof(*ev), 0);
    if (!ev) {
        // Increment drop counter
        __u32 key = 0;
        __u64 *drops = bpf_map_lookup_elem(&drop_counter, &key);
        if (drops) __sync_fetch_and_add(drops, 1);
        return 0;
    }

    ev->timestamp_ns  = bpf_ktime_get_ns();
    ev->cgroup_id     = cgroup_id;
    ev->cpu_id        = cpu_id;
    ev->pid           = bpf_get_current_pid_tgid() >> 32;
    ev->event_type    = EVENT_COUNTER;

    // Extract the sampled counter value from perf_event_data
    // ctx->sample_period is the period; ctx->regs has registers
    // Actual counter value is in the PMU overflow context
    bpf_probe_read_kernel(&ev->counter_value, sizeof(ev->counter_value),
                          (void *)&ctx->data.sample_period);
    ev->sample_period = ctx->data.sample_period;

    // Lookup tenant metadata for enrichment (best-effort, no failure on miss)
    struct tenant_meta *meta = bpf_map_lookup_elem(&cgroup_map, &cgroup_id);
    if (meta) {
        ev->resource_type = meta->primary_resource;
    } else {
        ev->resource_type = RESOURCE_UNKNOWN;
    }

    bpf_ringbuf_submit(ev, 0);
    return 0;
}

// ---------------------------------------------------------------------------
// IPC sampler — software event on instruction retire
// Paired sampling: instructions and cycles are sampled on the same tick
// to allow IPC computation per cgroup
// ---------------------------------------------------------------------------

SEC("perf_event")
int handle_ipc_sample(struct bpf_perf_event_data *ctx)
{
    __u64 cgroup_id = bpf_get_current_cgroup_id();
    __u32 key       = (__u32)(cgroup_id % MAX_TENANTS);

    struct ipc_accum *acc = bpf_map_lookup_elem(&ipc_accum_map, &key);
    if (!acc) return 0;

    // Emit IPC event every IPC_FLUSH_INTERVAL samples
    acc->instruction_count += ctx->data.sample_period;
    acc->sample_count       += 1;

    if (acc->sample_count >= IPC_FLUSH_INTERVAL) {
        struct counter_event *ev = bpf_ringbuf_reserve(&ring_events, sizeof(*ev), 0);
        if (ev) {
            ev->timestamp_ns  = bpf_ktime_get_ns();
            ev->cgroup_id     = cgroup_id;
            ev->cpu_id        = bpf_get_smp_processor_id();
            ev->pid           = bpf_get_current_pid_tgid() >> 32;
            ev->event_type    = EVENT_IPC;
            ev->resource_type = RESOURCE_COMPUTE_IPC;
            ev->counter_value = acc->instruction_count;
            ev->sample_period = acc->sample_count;
            bpf_ringbuf_submit(ev, 0);
        }
        acc->instruction_count = 0;
        acc->sample_count      = 0;
    }
    return 0;
}

// ---------------------------------------------------------------------------
// Tracepoint: NUMA page migration
// Fired when the kernel migrates pages between NUMA nodes
// ---------------------------------------------------------------------------

struct migrate_event_args {
    unsigned short common_type;
    unsigned char  common_flags;
    unsigned char  common_preempt_count;
    int            common_pid;
    int            succeeded;
    int            failed;
    int            errno;
    enum migrate_mode mode;
};

SEC("tracepoint/migrate/mm_migrate_pages")
int trace_numa_migration(struct migrate_event_args *ctx)
{
    if (ctx->succeeded == 0) return 0;

    struct counter_event *ev = bpf_ringbuf_reserve(&ring_events, sizeof(*ev), 0);
    if (!ev) return 0;

    ev->timestamp_ns  = bpf_ktime_get_ns();
    ev->cgroup_id     = bpf_get_current_cgroup_id();
    ev->cpu_id        = bpf_get_smp_processor_id();
    ev->pid           = bpf_get_current_pid_tgid() >> 32;
    ev->event_type    = EVENT_NUMA_MIGRATION;
    ev->resource_type = RESOURCE_NUMA_REMOTE;
    ev->counter_value = ctx->succeeded;   // pages migrated
    ev->sample_period = 1;

    bpf_ringbuf_submit(ev, 0);
    return 0;
}

// ---------------------------------------------------------------------------
// Tracepoint: memory reclaim (direct reclaim = memory pressure)
// Fired when a process stalls waiting for page reclaim
// ---------------------------------------------------------------------------

SEC("tracepoint/vmscan/mm_vmscan_direct_reclaim_begin")
int trace_direct_reclaim(void *ctx)
{
    struct counter_event *ev = bpf_ringbuf_reserve(&ring_events, sizeof(*ev), 0);
    if (!ev) return 0;

    ev->timestamp_ns  = bpf_ktime_get_ns();
    ev->cgroup_id     = bpf_get_current_cgroup_id();
    ev->cpu_id        = bpf_get_smp_processor_id();
    ev->pid           = bpf_get_current_pid_tgid() >> 32;
    ev->event_type    = EVENT_MEM_RECLAIM;
    ev->resource_type = RESOURCE_MEMORY_BW;
    ev->counter_value = 1;
    ev->sample_period = 1;

    bpf_ringbuf_submit(ev, 0);
    return 0;
}

// ---------------------------------------------------------------------------
// kprobe: track when MPI processes enter barrier (to suppress false attribution)
// Attached to PMPI_Barrier wrapper if LD_PRELOAD instrumentation is enabled
// ---------------------------------------------------------------------------

SEC("kprobe/sys_futex")
int trace_barrier_enter(struct pt_regs *ctx)
{
    // Heuristic: futex FUTEX_WAIT with very low IPC is likely MPI barrier wait
    // We emit a marker event so the attribution engine can filter it
    __u64 cgroup_id = bpf_get_current_cgroup_id();

    struct counter_event *ev = bpf_ringbuf_reserve(&ring_events, sizeof(*ev), 0);
    if (!ev) return 0;

    ev->timestamp_ns  = bpf_ktime_get_ns();
    ev->cgroup_id     = cgroup_id;
    ev->cpu_id        = bpf_get_smp_processor_id();
    ev->pid           = bpf_get_current_pid_tgid() >> 32;
    ev->event_type    = EVENT_BARRIER_ENTER;
    ev->resource_type = RESOURCE_COMPUTE_IPC;
    ev->counter_value = 0;
    ev->sample_period = 1;

    bpf_ringbuf_submit(ev, 0);
    return 0;
}

char LICENSE[] SEC("license") = "GPL";
