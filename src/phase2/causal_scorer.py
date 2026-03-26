"""
phase2/causal_scorer.py
------------------------
Phase 2 Task 2: Lagged cross-correlation causal attribution engine.

Given a DegradationEvent in victim_tenant, searches for the aggressor tenant
whose resource consumption time series is most correlated with the victim's
IPC degradation, with the aggressor leading the victim (positive lag).

Positive lag means: aggressor's consumption spike precedes victim's IPC drop
— consistent with causation. Negative lag would indicate the reverse, which
is unlikely to be causal.

Algorithm:
  1. Extract a retrospective window of TenantWindow records before the event
  2. For each (victim, aggressor, resource) triple:
     a. Build time series: aggressor resource consumption, victim IPC
     b. Normalize both to z-scores
     c. Compute cross-correlation at lags [0, max_lag] at lag_resolution intervals
     d. Record peak correlation and the lag at which it occurs
  3. Score = max peak cross-correlation across resources
  4. Rank all aggressors; top candidate above threshold is the attribution

This is intentionally a classical statistical approach (not learned) to:
  - Remain interpretable and auditable
  - Avoid needing labeled training data in Phase 2
  - Be fast enough for real-time operation (~5 ms per attribution query)
"""

from __future__ import annotations
import math
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Optional

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))
from common.config import AttributionConfig
from common.models import (
    TenantWindow, DegradationEvent, AttributionRecord, ResourceType
)
from common.utils import setup_logging, monotonic_ns

log = setup_logging()


# ---------------------------------------------------------------------------
# Time-series ring buffer for each (tenant, resource)
# ---------------------------------------------------------------------------

@dataclass
class TimeSeriesPoint:
    ts_ns: int
    value: float


class TimeSeries:
    """
    Fixed-capacity time-ordered ring buffer for one (tenant, resource) signal.
    Stores value normalized to per-window rates for cross-tenant comparison.
    """

    def __init__(self, capacity: int = 1000) -> None:
        self._buf: deque[TimeSeriesPoint] = deque(maxlen=capacity)

    def add(self, ts_ns: int, value: float) -> None:
        """Append a timestamped value to the ring buffer."""
        self._buf.append(TimeSeriesPoint(ts_ns, value))

    def window_slice(self, start_ns: int, end_ns: int) -> list[float]:
        """Return values within [start_ns, end_ns], in time order."""
        return [p.value for p in self._buf
                if start_ns <= p.ts_ns <= end_ns]

    def recent(self, n: int) -> list[float]:
        """Return the n most recent values in chronological order."""
        items = list(self._buf)
        return [p.value for p in items[-n:]]

    def __len__(self) -> int:
        return len(self._buf)


# ---------------------------------------------------------------------------
# Cross-correlation computation (no numpy dependency for portability)
# ---------------------------------------------------------------------------

def _mean(xs: list[float]) -> float:
    return sum(xs) / len(xs) if xs else 0.0


def _std(xs: list[float]) -> float:
    if len(xs) < 2:
        return 0.0
    m = _mean(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))


def _normalize(xs: list[float]) -> list[float]:
    """Z-score normalize a series."""
    m = _mean(xs)
    s = _std(xs)
    if s < 1e-9:
        return [0.0] * len(xs)
    return [(x - m) / s for x in xs]


def pearson_r(xs: list[float], ys: list[float]) -> float:
    """
    Pearson correlation coefficient between xs and ys.
    Requires equal length, returns 0 on degenerate input.
    """
    n = min(len(xs), len(ys))
    if n < 3:
        return 0.0
    xs, ys = xs[:n], ys[:n]
    mx, my = _mean(xs), _mean(ys)
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    den = math.sqrt(
        sum((x - mx) ** 2 for x in xs) *
        sum((y - my) ** 2 for y in ys)
    )
    return num / den if den > 1e-9 else 0.0


def lagged_cross_correlation(
    cause: list[float],
    effect: list[float],
    max_lag: int
) -> tuple[float, int]:
    """
    Compute cross-correlation of `cause` leading `effect` at lags 0..max_lag.

    A positive lag k means: effect[t] correlates with cause[t - k]
    i.e., cause preceded effect by k samples — consistent with causation.

    Returns:
        (peak_correlation, lag_at_peak)
    """
    n = min(len(cause), len(effect))
    if n < max_lag + 3:
        return 0.0, 0

    best_r, best_lag = 0.0, 0
    for lag in range(0, min(max_lag + 1, n - 2)):
        # effect[lag:n] correlates with cause[0:n-lag]
        r = pearson_r(cause[: n - lag], effect[lag: n])
        if r > best_r:
            best_r, best_lag = r, lag

    return best_r, best_lag


# ---------------------------------------------------------------------------
# Confidence calibrator (fitted in Phase 5 from ground truth data)
# ---------------------------------------------------------------------------

class ConfidenceCalibrator:
    """
    Maps attribution score (Pearson r) to calibrated probability of true attribution.

    Two calibration methods:
      - Isotonic regression: non-parametric, monotone, fitted from (r, label) pairs.
        Best when you have ≥ 100 labelled examples from Phase 5 ground truth.
      - Platt scaling: fits a logistic sigmoid σ(Ar + B) from the same data.
        Better for small datasets or when isotonic overfits.

    Usage:
        cal = ConfidenceCalibrator()
        cal.fit(scores=[0.3, 0.5, 0.7, 0.8], labels=[0, 0, 1, 1])
        conf = cal.predict(0.65)

    Serialization:
        cal.save("/tmp/calibrator.json")
        cal2 = ConfidenceCalibrator.load("/tmp/calibrator.json")
    """

    def __init__(self) -> None:
        self._fitted     = False
        self._method     = "logistic"   # "isotonic" | "platt" | "logistic"
        self._iso_scores: list[float] = []
        self._iso_probs:  list[float] = []
        self._platt_a: float = 10.0     # logistic k
        self._platt_b: float = -0.55    # logistic -r0

    def fit(self, scores: list[float], labels: list[int],
            method: str = "auto") -> None:
        """
        Fit calibration from (score, label) pairs.
        labels: 1 = true attribution, 0 = false attribution.
        method: "isotonic" | "platt" | "auto" (chooses based on sample size).
        """
        if len(scores) != len(labels):
            raise ValueError("scores and labels must have equal length")
        if len(scores) < 4:
            raise ValueError("Need at least 4 samples to fit calibration")

        n = len(scores)
        if method == "auto":
            method = "isotonic" if n >= 50 else "platt"

        if method == "isotonic":
            self._fit_isotonic(scores, labels)
        else:
            self._fit_platt(scores, labels)

        self._fitted = True
        self._method = method
        log.info("Confidence calibrator fitted",
                 method=method, n_samples=n)

    def _fit_isotonic(self, scores: list[float], labels: list[int]) -> None:
        """
        Fit isotonic regression: monotone non-decreasing mapping from r to P(TP).
        Uses pool-adjacent-violators algorithm.
        """
        # Sort by score
        pairs = sorted(zip(scores, labels), key=lambda x: x[0])
        xs = [p[0] for p in pairs]
        ys = [float(p[1]) for p in pairs]

        # Pool-adjacent-violators (PAV) to enforce monotonicity
        # Groups values into blocks with equal (pooled mean) probability
        blocks: list[list[float]] = [[y] for y in ys]
        while True:
            merged = False
            i = 0
            while i < len(blocks) - 1:
                if _mean(blocks[i]) > _mean(blocks[i + 1]):
                    blocks[i] = blocks[i] + blocks[i + 1]
                    blocks.pop(i + 1)
                    merged = True
                else:
                    i += 1
            if not merged:
                break

        # Reconstruct (score, prob) pairs
        flat_probs: list[float] = []
        for block in blocks:
            p = _mean(block)
            flat_probs.extend([p] * len(block))

        # Deduplicate: keep one (score, prob) per unique score
        seen_scores: dict[float, float] = {}
        for s, p in zip(xs, flat_probs):
            seen_scores[s] = p

        self._iso_scores = sorted(seen_scores.keys())
        self._iso_probs  = [seen_scores[s] for s in self._iso_scores]

    def _fit_platt(self, scores: list[float], labels: list[int]) -> None:
        """
        Fit Platt scaling: logistic σ(A*r + B) by gradient descent.
        """
        # Simple gradient descent on log-loss
        A, B = self._platt_a, self._platt_b
        lr, n_iter = 0.01, 500
        for _ in range(n_iter):
            dA = dB = 0.0
            for s, y in zip(scores, labels):
                z = A * s + B
                # Numerically stable sigmoid
                p = 1.0 / (1.0 + math.exp(-max(-500, min(500, z))))
                err = p - y
                dA += err * s
                dB += err
            n = len(scores)
            A -= lr * dA / n
            B -= lr * dB / n
        self._platt_a = A
        self._platt_b = B

    def predict(self, r: float) -> float:
        """Return calibrated confidence for attribution score r."""
        if not self._fitted:
            # Fallback logistic
            return 1.0 / (1.0 + math.exp(-10.0 * (r - 0.55)))

        if self._method == "isotonic" and self._iso_scores:
            return self._interpolate_isotonic(r)
        else:
            z = self._platt_a * r + self._platt_b
            return 1.0 / (1.0 + math.exp(-max(-500, min(500, z))))

    def _interpolate_isotonic(self, r: float) -> float:
        """Linear interpolation within the fitted isotonic curve."""
        if r <= self._iso_scores[0]:
            return self._iso_probs[0]
        if r >= self._iso_scores[-1]:
            return self._iso_probs[-1]
        # Binary search for bracket
        lo, hi = 0, len(self._iso_scores) - 1
        while lo < hi - 1:
            mid = (lo + hi) // 2
            if self._iso_scores[mid] <= r:
                lo = mid
            else:
                hi = mid
        # Linear interpolation
        x0, x1 = self._iso_scores[lo], self._iso_scores[hi]
        y0, y1 = self._iso_probs[lo],  self._iso_probs[hi]
        t = (r - x0) / (x1 - x0) if x1 > x0 else 0.0
        return y0 + t * (y1 - y0)

    def calibration_error(self, scores: list[float],
                          labels: list[int], n_bins: int = 10) -> float:
        """
        Expected Calibration Error (ECE): mean absolute difference between
        predicted confidence and empirical accuracy within score bins.
        Lower is better; 0.0 is perfect calibration.
        """
        if not scores:
            return 0.0
        bins: dict[int, list] = {i: [] for i in range(n_bins)}
        for s, y in zip(scores, labels):
            bin_idx = min(n_bins - 1, int(s * n_bins))
            bins[bin_idx].append((self.predict(s), y))

        ece = 0.0
        n = len(scores)
        for b_items in bins.values():
            if not b_items:
                continue
            preds  = [x[0] for x in b_items]
            actual = [x[1] for x in b_items]
            ece += len(b_items) / n * abs(_mean(preds) - _mean(actual))
        return ece

    def save(self, path: str) -> None:
        import json
        data = {
            "fitted":     self._fitted,
            "method":     self._method,
            "iso_scores": self._iso_scores,
            "iso_probs":  self._iso_probs,
            "platt_a":    self._platt_a,
            "platt_b":    self._platt_b,
        }
        with open(path, "w") as f:
            json.dump(data, f, indent=2)

    @classmethod
    def load(cls, path: str) -> "ConfidenceCalibrator":
        import json
        with open(path) as f:
            data = json.load(f)
        cal = cls()
        cal._fitted     = data["fitted"]
        cal._method     = data["method"]
        cal._iso_scores = data["iso_scores"]
        cal._iso_probs  = data["iso_probs"]
        cal._platt_a    = data["platt_a"]
        cal._platt_b    = data["platt_b"]
        return cal


# ---------------------------------------------------------------------------
# Causal scorer
# ---------------------------------------------------------------------------

class CausalScorer:
    """
    Maintains per-tenant resource time series and scores attribution
    candidates when a DegradationEvent is received.

    Usage:
        scorer = CausalScorer(cfg)
        # Feed it windows as they arrive from the collector:
        scorer.ingest_window(window)
        # Ask for attribution when a degradation is detected:
        records = scorer.score(degradation_event)
    """

    # Resources used for cross-correlation (in priority order)
    ATTRIBUTION_RESOURCES = [
        ResourceType.LLC,
        ResourceType.MEMORY_BW,
        ResourceType.NUMA_REMOTE,
        ResourceType.PCIE,
    ]

    # IPC series key
    IPC_KEY = "ipc"

    def __init__(self, cfg: AttributionConfig,
                 calibrator: "ConfidenceCalibrator | None" = None) -> None:
        self._cfg        = cfg
        self._calibrator = calibrator
        # {tenant_id: {resource_key: TimeSeries}}
        self._series: dict[str, dict[str, TimeSeries]] = defaultdict(
            lambda: defaultdict(TimeSeries)
        )

    def set_calibrator(self, calibrator: "ConfidenceCalibrator") -> None:
        """Attach a fitted calibrator; can be called after Phase 5 fitting."""
        self._calibrator = calibrator
        log.info("Confidence calibrator attached", method=calibrator._method)

    def ingest_window(self, window: TenantWindow) -> None:
        """Feed one window's telemetry into the time series store."""
        ts = window.window_end_ns
        tid = window.tenant_id
        store = self._series[tid]

        # IPC (victim signal)
        if window.cycles > 0:
            store[self.IPC_KEY].add(ts, window.ipc)

        # Resource consumption signals (aggressor signals)
        if window.llc_misses > 0:
            rate = window.llc_misses / max(window.duration_ms, 1.0) * 1000
            store[str(ResourceType.LLC)].add(ts, rate)

        if window.mem_bw_bytes > 0:
            bw_mbps = window.mem_bw_bytes / max(window.duration_ms, 1.0) / 1024
            store[str(ResourceType.MEMORY_BW)].add(ts, bw_mbps)

        if window.numa_remote_accesses > 0:
            store[str(ResourceType.NUMA_REMOTE)].add(ts, float(window.numa_remote_accesses))

        if window.pcie_txn_count > 0:
            store[str(ResourceType.PCIE)].add(ts, float(window.pcie_txn_count))

    def score(self, event: DegradationEvent) -> list[AttributionRecord]:
        """
        Score all candidate aggressors against the victim's degradation event.
        Returns a ranked list of AttributionRecords (highest score first).
        """
        t0 = time.monotonic()
        victim_id = event.tenant_id

        # Retrospective window for correlation
        retro_s   = self._cfg.attribution_window_s
        end_ns    = event.window_end_ns
        start_ns  = end_ns - int(retro_s * 1e9)

        # Victim IPC series
        victim_ipc_raw = self._series[victim_id][self.IPC_KEY].window_slice(
            start_ns, end_ns
        )
        if len(victim_ipc_raw) < 5:
            log.debug("Insufficient victim IPC history",
                      tenant=victim_id, samples=len(victim_ipc_raw))
            return []

        # Invert IPC so we're correlating high aggressor usage → high victim degradation
        victim_signal = [-v for v in victim_ipc_raw]

        # Lag grid (in samples, not time — windows are uniform)
        window_ms   = self._cfg.max_lag_ms
        lag_res_ms  = self._cfg.lag_resolution_ms
        max_lag_samples = max(1, int(window_ms / lag_res_ms))

        records: list[AttributionRecord] = []

        for aggressor_id, aggressor_store in self._series.items():
            if aggressor_id == victim_id:
                continue

            for resource in self.ATTRIBUTION_RESOURCES:
                resource_key = str(resource)
                if resource_key not in aggressor_store:
                    continue

                agg_series = aggressor_store[resource_key].window_slice(
                    start_ns, end_ns
                )
                if len(agg_series) < 5:
                    continue

                # Align series lengths
                n = min(len(agg_series), len(victim_signal))
                agg_trimmed    = agg_series[-n:]
                victim_trimmed = victim_signal[-n:]

                peak_r, lag = lagged_cross_correlation(
                    agg_trimmed, victim_trimmed, max_lag_samples
                )

                if peak_r < self._cfg.min_correlation:
                    continue

                # Compute aggressor utilization (fraction of max observed)
                agg_max = max(agg_trimmed) if agg_trimmed else 1.0
                agg_mean = _mean(agg_trimmed)
                utilization = agg_mean / max(agg_max, 1e-9)

                if utilization < self._cfg.min_aggressor_utilization:
                    continue

                lag_ms = lag * lag_res_ms

                record = AttributionRecord(
                    victim_tenant_id      = victim_id,
                    aggressor_tenant_id   = aggressor_id,
                    node_id               = event.node_id,
                    resource_type         = resource,
                    degradation_event     = event,
                    attribution_score     = peak_r,
                    confidence            = self._score_to_confidence(
                        peak_r, self._calibrator
                    ),
                    aggressor_consumption = utilization,
                    lag_ms                = lag_ms,
                )
                records.append(record)

        records.sort(key=lambda r: r.attribution_score, reverse=True)

        elapsed_ms = (time.monotonic() - t0) * 1000
        log.info("Attribution scored",
                 victim           = victim_id,
                 candidates_found = len(records),
                 elapsed_ms       = f"{elapsed_ms:.1f}")

        return records

    @staticmethod
    def _score_to_confidence(r: float, _calibrator: "ConfidenceCalibrator | None" = None) -> float:
        """
        Map Pearson r → confidence probability.
        Uses a fitted ConfidenceCalibrator if available (set after Phase 5 calibration),
        otherwise falls back to a logistic function with empirically chosen parameters.
        """
        if _calibrator is not None:
            return _calibrator.predict(r)
        # Fallback logistic: 1 / (1 + exp(-k*(r - r0)))
        # k=10, r0=0.55: 50% confidence at r=0.55, ~90% at r=0.75, ~10% at r=0.35
        import math
        k, r0 = 10.0, 0.55
        return 1.0 / (1.0 + math.exp(-k * (r - r0)))

    def tenant_count(self) -> int:
        """Number of distinct tenants with time-series data loaded."""
        return len(self._series)
