"""In-process Prometheus metrics registry."""

from __future__ import annotations

import threading
from collections import defaultdict


class MetricsRegistry:
    """Thread-safe counters and latency summaries."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[str, float] = defaultdict(float)
        self._latency_sum: float = 0.0
        self._latency_count: int = 0

    def inc(self, name: str, amount: float = 1.0) -> None:
        """Increment a named counter."""
        with self._lock:
            self._counters[name] += amount

    def observe_batch_latency(self, seconds: float) -> None:
        """Record a pipeline batch duration."""
        with self._lock:
            self._latency_sum += seconds
            self._latency_count += 1

    def snapshot(self) -> dict[str, float]:
        """Return a copy of current metric values."""
        with self._lock:
            values = dict(self._counters)
            values["batch_latency_seconds_sum"] = self._latency_sum
            values["batch_latency_seconds_count"] = float(self._latency_count)
            if self._latency_count:
                values["batch_latency"] = self._latency_sum / self._latency_count
            else:
                values["batch_latency"] = 0.0
            return values

    def render_prometheus(self) -> str:
        """Render metrics in Prometheus text exposition format."""
        snap = self.snapshot()
        lines = [
            "# HELP streamsync_ingested_total Events accepted onto topics.",
            "# TYPE streamsync_ingested_total counter",
            f"streamsync_ingested_total {snap.get('ingested', 0.0)}",
            "# HELP streamsync_transformed_total Events successfully transformed.",
            "# TYPE streamsync_transformed_total counter",
            f"streamsync_transformed_total {snap.get('transformed', 0.0)}",
            "# HELP streamsync_deduplicated_total Duplicate events skipped by pipelines.",
            "# TYPE streamsync_deduplicated_total counter",
            f"streamsync_deduplicated_total {snap.get('deduplicated', 0.0)}",
            "# HELP streamsync_dlq_count Events currently routed to a dead-letter queue.",
            "# TYPE streamsync_dlq_count counter",
            f"streamsync_dlq_count {snap.get('dlq_count', 0.0)}",
            "# HELP streamsync_sink_writes_total Successful sink deliveries.",
            "# TYPE streamsync_sink_writes_total counter",
            f"streamsync_sink_writes_total {snap.get('sink_writes', 0.0)}",
            "# HELP streamsync_batch_latency Pipeline batch processing latency in seconds.",
            "# TYPE streamsync_batch_latency summary",
            f"streamsync_batch_latency_sum {snap.get('batch_latency_seconds_sum', 0.0)}",
            f"streamsync_batch_latency_count {snap.get('batch_latency_seconds_count', 0.0)}",
            f"streamsync_batch_latency {snap.get('batch_latency', 0.0)}",
            "# HELP streamsync_filtered_total Events dropped by filter transforms.",
            "# TYPE streamsync_filtered_total counter",
            f"streamsync_filtered_total {snap.get('filtered', 0.0)}",
            "# HELP streamsync_replayed_total DLQ events successfully replayed.",
            "# TYPE streamsync_replayed_total counter",
            f"streamsync_replayed_total {snap.get('replayed', 0.0)}",
        ]
        return "\n".join(lines) + "\n"

    def reset(self) -> None:
        """Clear all metrics (used by tests)."""
        with self._lock:
            self._counters.clear()
            self._latency_sum = 0.0
            self._latency_count = 0


metrics = MetricsRegistry()
