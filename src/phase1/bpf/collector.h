/* phase1/bpf/collector.h
 * ----------------------
 * Shared data structures between the eBPF kernel programs (collector.bpf.c)
 * and the userspace daemon (collector_daemon.py).
 *
 * Python ctypes equivalents are generated from this header by
 * scripts/gen_ctypes.py at build time.
 */

#pragma once
#include <linux/types.h>

// ---------------------------------------------------------------------------
// Tunables (mirrored in common/config.py)
// ---------------------------------------------------------------------------

#define MAX_TENANTS         64
#define IPC_FLUSH_INTERVAL  100     /* Flush IPC accum after N instruction samples */
#define RING_BUF_PAGES      512     /* Must be power of 2; 2 MB default */

// ---------------------------------------------------------------------------
// Event types
// ---------------------------------------------------------------------------

enum event_type {
    EVENT_COUNTER        = 0,   /* Hardware PMU counter overflow */
    EVENT_IPC            = 1,   /* IPC accumulator flush */
    EVENT_NUMA_MIGRATION = 2,   /* Page migrated between NUMA nodes */
    EVENT_MEM_RECLAIM    = 3,   /* Direct memory reclaim begin */
    EVENT_BARRIER_ENTER  = 4,   /* MPI barrier / futex wait detected */
    EVENT_FABRIC         = 5,   /* HCA counter update (filled by userspace) */
};

// ---------------------------------------------------------------------------
// Resource types (must match common/models.py ResourceType)
// ---------------------------------------------------------------------------

enum resource_type {
    RESOURCE_LLC          = 0,
    RESOURCE_MEMORY_BW    = 1,
    RESOURCE_NUMA_REMOTE  = 2,
    RESOURCE_PCIE         = 3,
    RESOURCE_COMPUTE_IPC  = 4,
    RESOURCE_INTERCONNECT = 5,
    RESOURCE_GPU_SM       = 6,
    RESOURCE_UNKNOWN      = 255,
};

// ---------------------------------------------------------------------------
// Kernel → userspace event (written to ring buffer)
// ---------------------------------------------------------------------------

struct counter_event {
    __u64  timestamp_ns;    /* bpf_ktime_get_ns() */
    __u64  cgroup_id;       /* bpf_get_current_cgroup_id() */
    __u64  counter_value;   /* PMU counter delta since last sample */
    __u32  cpu_id;          /* Logical CPU */
    __u32  pid;             /* Process ID */
    __u64  sample_period;   /* Sampling period (events) */
    __u8   event_type;      /* enum event_type */
    __u8   resource_type;   /* enum resource_type */
    __u8   pmu_slot;        /* Which PMU counter slot */
    __u8   _pad;
} __attribute__((packed));

// ---------------------------------------------------------------------------
// Tenant metadata (stored in cgroup_map by userspace, read by BPF)
// ---------------------------------------------------------------------------

struct tenant_meta {
    __u64  cgroup_id;
    __u8   primary_resource;   /* enum resource_type — dominant workload resource */
    __u8   workload_class;     /* from WorkloadClass enum */
    __u16  tenant_idx;         /* Dense index for array maps */
    char   tenant_name[24];    /* Short human-readable label */
};

// ---------------------------------------------------------------------------
// Per-CPU IPC accumulator (in ipc_accum_map)
// ---------------------------------------------------------------------------

struct ipc_accum {
    __u64  instruction_count;
    __u64  cycle_count;
    __u32  sample_count;
    __u32  _pad;
};
