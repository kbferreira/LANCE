#!/usr/bin/env python3
"""
phase4/enforcement_loop.py
---------------------------
Phase 4: End-to-end enforcement loop.

Consumes AttributionRecords from Phase 2, decides enforcement actions
via a per-resource PI controller, applies them via resctrl (CAT/MBA)
or NUMA rebinding, and monitors victim IPC recovery.

Control law:
  error(t)    = target_ipc - observed_ipc(t)
  integral(t) = integral(t-1) + error(t) * dt
  output(t)   = Kp * error(t) + Ki * integral(t)

  For MBA: output(t) maps to bandwidth throttle reduction in aggressor.
  For CAT: output(t) maps to LLC way reduction in aggressor.

Anti-windup: integral is clamped to prevent unbounded growth when throttle
hits the floor (mba_min_throttle_pct).

Auto-revert: if victim IPC recovers above baseline within revert_after_s,
the enforcement is relaxed linearly back to full allocation.

Usage:
    sudo python3 phase4/enforcement_loop.py
    sudo python3 phase4/enforcement_loop.py --dry-run   # log actions, no writes
"""

from __future__ import annotations
import argparse
import pickle
import signal
import socket
import struct
import sys
import time
import threading
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).parent.parent))
from common.config import Config
from common.models import (
    AttributionRecord, EnforcementDecision, EnforcementAction,
    ResourceType,
)
from common.utils import setup_logging, monotonic_ns

from phase4.resctrl_controller import ResctrlController
from phase4.numa_rebinder import NUMARebinder

log = setup_logging()


# ---------------------------------------------------------------------------
# PI controller
# ---------------------------------------------------------------------------

@dataclass
class PIState:
    """Per (tenant, resource) PI controller state."""
    integral:        float = 0.0
    last_error:      float = 0.0
    last_update_ns:  int   = 0
    output:          float = 0.0   # Current controller output


class PIController:
    """
    Proportional-Integral controller for enforcement magnitude.
    Output is a throttle adjustment (0.0 = no change, 1.0 = max throttle).
    """

    def __init__(self, kp: float, ki: float,
                 output_min: float = 0.0, output_max: float = 1.0) -> None:
        self.kp         = kp
        self.ki         = ki
        self.output_min = output_min
        self.output_max = output_max
        self._states: dict[str, PIState] = defaultdict(PIState)

    def update(self, key: str, error: float) -> float:
        """
        Update controller for `key` with current `error`.
        Returns controller output in [output_min, output_max].
        """
        state = self._states[key]
        now = monotonic_ns()

        dt = (now - state.last_update_ns) / 1e9 if state.last_update_ns > 0 else 0.05
        dt = min(dt, 1.0)   # Cap dt to 1s to avoid windup on stale updates

        # Integral with anti-windup clamping
        new_integral = state.integral + error * dt
        new_integral = max(self.output_min / max(self.ki, 1e-9),
                           min(self.output_max / max(self.ki, 1e-9),
                               new_integral))

        output = self.kp * error + self.ki * new_integral
        output = max(self.output_min, min(self.output_max, output))

        state.integral      = new_integral
        state.last_error    = error
        state.last_update_ns = now
        state.output        = output

        return output

    def reset(self, key: str) -> None:
        """Reset integral state for a controller key, clearing wind-up."""
        self._states.pop(key, None)


# ---------------------------------------------------------------------------
# Enforcement decision maker
# ---------------------------------------------------------------------------

class EnforcementDecisionMaker:
    """
    Translates AttributionRecords into EnforcementDecisions.

    Priority:
      1. LLC attribution  → CAT (fast, sub-ms reconfiguration)
      2. Memory BW attribution → MBA (fast, sub-ms)
      3. NUMA remote attribution → NUMA rebind (slow, 10–100 ms)
      4. PCIe / interconnect → log only (no direct control knob yet)
    """

    RESOURCE_TO_ACTION = {
        ResourceType.LLC:         EnforcementAction.CAT_PARTITION,
        ResourceType.MEMORY_BW:   EnforcementAction.MBA_THROTTLE,
        ResourceType.NUMA_REMOTE: EnforcementAction.NUMA_REBIND,
        ResourceType.PCIE:        EnforcementAction.NONE,           # Informational only
        ResourceType.INTERCONNECT: EnforcementAction.NONE,
    }

    def __init__(self, cfg: Config) -> None:
        self._cfg = cfg.enforcement
        self._pi  = PIController(
            kp = cfg.enforcement.pi_kp,
            ki = cfg.enforcement.pi_ki,
        )

    def decide(self, record: AttributionRecord) -> Optional[EnforcementDecision]:
        """Translate an AttributionRecord into an EnforcementDecision, or None if below dead-band."""
        # Dead-band checks first — configured thresholds take priority
        if record.confidence < self._cfg.dead_band_confidence:
            return None
        if record.degradation_event.ipc_drop_fraction < self._cfg.dead_band_ipc_fraction:
            return None

        action = self.RESOURCE_TO_ACTION.get(record.resource_type, EnforcementAction.NONE)
        if action == EnforcementAction.NONE:
            log.debug("No enforcement action for resource",
                      resource=record.resource_type.name,
                      aggressor=record.aggressor_tenant_id)
            return None

        # Error signal: fraction of IPC still degraded
        error = record.degradation_event.ipc_drop_fraction
        pi_key = f"{record.aggressor_tenant_id}:{record.resource_type.name}"
        pi_output = self._pi.update(pi_key, error)

        # Translate PI output to action parameter
        if action == EnforcementAction.MBA_THROTTLE:
            # Throttle aggressor BW proportionally to PI output
            # pi_output=1.0 → minimum BW, pi_output=0.0 → no throttle
            current_pct = 100
            new_pct = int(100 - pi_output * (100 - self._cfg.mba_min_throttle_pct))
            new_pct = max(self._cfg.mba_min_throttle_pct, new_pct)
            parameter = float(new_pct)

        elif action == EnforcementAction.CAT_PARTITION:
            # Reduce aggressor LLC ways proportionally
            # Requires knowing total ways; use 10 as default here, injected in loop
            parameter = pi_output   # Fraction of ways to reduce (0.0–1.0)

        elif action == EnforcementAction.NUMA_REBIND:
            parameter = 1.0   # NUMA rebind is binary: do it or don't

        else:
            return None

        return EnforcementDecision(
            attribution       = record,
            action            = action,
            target_tenant_id  = record.aggressor_tenant_id,
            parameter         = parameter,
        )

    def reset(self, tenant_id: str, resource: ResourceType) -> None:
        """Reset the PI controller state for a tenant/resource pair after enforcement is reverted."""
        pi_key = f"{tenant_id}:{resource.name}"
        self._pi.reset(pi_key)


# ---------------------------------------------------------------------------
# Enforcement loop
# ---------------------------------------------------------------------------

class EnforcementLoop:

    def __init__(self, cfg: Config, dry_run: bool = False) -> None:
        self._cfg      = cfg
        self._dry_run  = dry_run
        self._ecfg     = cfg.enforcement
        self._maker    = EnforcementDecisionMaker(cfg)
        self._resctrl  = ResctrlController(cfg.enforcement)
        self._rebinder = NUMARebinder(cfg.enforcement, dry_run=dry_run)
        self._stats    = defaultdict(int)

        # Active enforcements: {aggressor_tenant_id → EnforcementDecision}
        self._active: dict[str, EnforcementDecision] = {}
        self._active_lock = threading.Lock()

        # Victim IPC tracking for auto-revert
        self._victim_ipc: dict[str, float] = {}

        # Auto-revert thread
        threading.Thread(target=self._revert_loop, daemon=True).start()

    def ingest_attribution(self, record: AttributionRecord) -> None:
        """Process one AttributionRecord and apply enforcement if it meets the dead-band threshold."""
        decision = self._maker.decide(record)
        if not decision:
            return
        self._apply(decision)

    def update_ipc(self, tenant_id: str, ipc: float) -> None:
        """Called with fresh IPC measurements to drive auto-revert logic."""
        self._victim_ipc[tenant_id] = ipc

    def _apply(self, decision: EnforcementDecision) -> None:
        if self._dry_run:
            log.info("[DRY-RUN] Enforcement",
                     action    = decision.action.name,
                     aggressor = decision.target_tenant_id,
                     parameter = decision.parameter)
            return

        success = False
        if decision.action == EnforcementAction.MBA_THROTTLE:
            success = self._resctrl.set_mba_throttle(
                decision.target_tenant_id, int(decision.parameter)
            )
        elif decision.action == EnforcementAction.CAT_PARTITION:
            # Convert fraction to way count
            cap = self._resctrl._cap
            total_ways = cap.num_llc_ways if cap.available else 10
            reduction  = int(decision.parameter * total_ways * 0.5)  # cap at 50% reduction
            new_ways   = max(self._ecfg.cat_min_ways, total_ways - reduction)
            success    = self._resctrl.set_llc_ways(decision.target_tenant_id, new_ways)
        elif decision.action == EnforcementAction.NUMA_REBIND:
            success = self._rebinder.rebind(decision.target_tenant_id)

        decision.applied_at_ns = monotonic_ns()
        self._stats["enforcements_applied"] += 1
        if not success:
            self._stats["enforcement_failures"] += 1

        with self._active_lock:
            self._active[decision.target_tenant_id] = decision

        log.info("Enforcement applied",
                 action    = decision.action.name,
                 aggressor = decision.target_tenant_id,
                 parameter = decision.parameter,
                 success   = success)

    def _revert_loop(self) -> None:
        """Periodically check if victim IPC has recovered and revert enforcement."""
        while True:
            time.sleep(self._ecfg.control_interval_ms / 1000.0)
            with self._active_lock:
                to_revert = []
                now = monotonic_ns()
                for tid, decision in self._active.items():
                    applied_ns = decision.applied_at_ns or now
                    age_s = (now - applied_ns) / 1e9

                    # Auto-revert condition: either victim recovered or max time elapsed
                    victim_id  = decision.attribution.victim_tenant_id
                    victim_ipc = self._victim_ipc.get(victim_id, 0.0)
                    baseline   = decision.attribution.degradation_event.baseline_ipc
                    recovered  = (baseline > 0 and
                                  victim_ipc >= baseline * 0.95)  # within 5% of baseline

                    if recovered or age_s >= self._ecfg.revert_after_s:
                        to_revert.append((tid, decision, "recovered" if recovered else "timeout"))

            for tid, decision, reason in to_revert:
                self._revert(tid, decision, reason)

    def _revert(self, tenant_id: str, decision: EnforcementDecision, reason: str) -> None:
        if not self._dry_run:
            self._resctrl.reset_tenant(tenant_id)

        self._maker.reset(tenant_id, decision.attribution.resource_type)
        decision.reverted_at_ns = monotonic_ns()
        self._stats["enforcements_reverted"] += 1

        with self._active_lock:
            self._active.pop(tenant_id, None)

        log.info("Enforcement reverted",
                 aggressor = tenant_id,
                 reason    = reason)

    def run(self) -> None:
        sock_path = self._cfg.attribution.attribution_socket

        def _shutdown(sig, frame):
            log.info("Enforcement loop shutting down")
            if not self._dry_run:
                self._resctrl.cleanup_all()
            log.info("Enforcement loop stopped", **dict(self._stats))
            sys.exit(0)

        signal.signal(signal.SIGINT, _shutdown)
        signal.signal(signal.SIGTERM, _shutdown)

        log.info("Enforcement loop starting",
                 dry_run   = self._dry_run,
                 resctrl   = self._resctrl.available,
                 socket    = sock_path)

        while True:
            try:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
                    s.connect(sock_path)
                    log.info("Connected to attribution engine")
                    while True:
                        header = _recv_exactly(s, 4)
                        if not header:
                            break
                        (length,) = struct.unpack(">I", header)
                        data = _recv_exactly(s, length)
                        if not data:
                            break
                        record: AttributionRecord = pickle.loads(data)
                        self._stats["attributions_received"] += 1
                        self.ingest_attribution(record)
            except (ConnectionRefusedError, FileNotFoundError):
                log.warning("Attribution engine not available, retrying in 2s")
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

def main():
    parser = argparse.ArgumentParser(
        description="LANCE enforcement loop"
    )
    parser.add_argument("--config",  type=str, default=None)
    parser.add_argument("--dry-run", action="store_true",
                        help="Log enforcement decisions without applying them")
    args = parser.parse_args()

    if not args.dry_run and os.geteuid() != 0:
        print("[ERROR] Enforcement loop requires root for resctrl writes. "
              "Use --dry-run for testing.")
        sys.exit(1)

    cfg = Config.from_file(args.config) if args.config else Config()
    EnforcementLoop(cfg, dry_run=args.dry_run).run()


import os
if __name__ == "__main__":
    main()
