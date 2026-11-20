"""In-memory slow-request statistics over closed collection windows.

The sampler records one observation for every collection window it closes,
*including* windows that were dropped because they held no ERROR span.  The
counters therefore depend only on what was admitted before a window's deadline:
pausing the archive, a failed SQLite write or a later retry never change them.

For each window the observer keeps the earliest-admitted rootless span.  A
window counts as a request for a service only when that span is a SERVER span
of that service and carries a complete, ordered pair of timestamps.  A request
is slow when its duration is strictly greater than 500 ms.

Statistics reset on process start because nothing here is persisted.
"""

from __future__ import annotations

import threading
from collections import deque
from typing import Callable, Iterable, Optional

from .models import SpanRecord, WindowObservation

STATS_WINDOW_SECONDS = 600.0
SLOW_THRESHOLD_NS = 500_000_000
SERVER_KIND = "SERVER"

# A hard cap keeps memory finite even at a very high window rate.  Ten minutes
# of observations is the query horizon; the cap is a safety net only.
MAX_OBSERVATIONS = 100_000


class SlowRequestStats:
    """Thread-safe rolling window of collection-window observations."""

    def __init__(
        self,
        *,
        window_seconds: float = STATS_WINDOW_SECONDS,
        threshold_ns: int = SLOW_THRESHOLD_NS,
        max_observations: int = MAX_OBSERVATIONS,
    ) -> None:
        self.window_seconds = float(window_seconds)
        self.threshold_ns = int(threshold_ns)
        self.max_observations = int(max_observations)
        self._lock = threading.Lock()
        # Ordered by deadline (record_window is fed in deadline order) so the
        # horizon can be pruned from the left.  _by_key is the live index.
        self._observations: "deque[WindowObservation]" = deque()
        self._by_key: dict[tuple[str, float], WindowObservation] = {}

    # --------------------------------------------------------------- writing
    def record_window(
        self,
        trace_id: str,
        deadline: float,
        spans: Iterable[SpanRecord],
        now: float,
    ) -> None:
        """Record the outcome of one closed window exactly once.

        ``spans`` is the snapshot held at expiry.  The root candidate is the
        rootless span with the smallest admission sequence number.
        """

        roots = [span for span in spans if span.parent_span_id is None]
        root = min(roots, key=lambda span: (span.seq, span.span_id)) if roots else None
        observation = WindowObservation(
            trace_id=trace_id,
            deadline=deadline,
            root_service=root.service_name if root else None,
            root_kind=root.kind if root else None,
            root_name=root.name if root else None,
            root_start_ns=_as_int(root.start_time_ns) if root else None,
            root_end_ns=_as_int(root.end_time_ns) if root else None,
        )
        with self._lock:
            key = (trace_id, deadline)
            if key in self._by_key:
                return
            self._by_key[key] = observation
            self._observations.append(observation)
            self._prune_locked(now)
            while len(self._observations) > self.max_observations:
                removed = self._observations.popleft()
                self._by_key.pop((removed.trace_id, removed.deadline), None)

    def mark_archived(
        self, trace_id: str, deadline: float, version: Optional[int]
    ) -> None:
        """Tie a committed archive version to the window that produced it."""

        if version is None:
            return
        with self._lock:
            observation = self._by_key.get((trace_id, deadline))
            if observation is not None and observation.version is None:
                observation.version = int(version)

    def _prune_locked(self, now: float) -> None:
        cutoff = now - self.window_seconds
        while self._observations and self._observations[0].deadline < cutoff:
            removed = self._observations.popleft()
            self._by_key.pop((removed.trace_id, removed.deadline), None)

    # -------------------------------------------------------------- querying
    def services(self, now: float) -> list[str]:
        """Distinct services with countable SERVER windows in the horizon."""

        with self._lock:
            self._prune_locked(now)
            names = {
                observation.root_service
                for observation in self._observations
                if observation.root_service
                and observation.root_kind == SERVER_KIND
                and observation.duration_ns is not None
            }
        return sorted(names)

    def summary(
        self,
        service: str,
        now: float,
        version_lookup: Optional[Callable[[str], Optional[int]]] = None,
    ) -> dict:
        """Counters and the best still-valid sample for ``service``.

        Only windows that closed inside ``[now - window, now]`` are considered.
        The sample is the slowest candidate (ties: earlier deadline, then
        ascending trace id) whose archive version still matches the version
        committed for *that* window.  Only slow candidates are looked up, so
        the archive is consulted solely for this batch of slow requests.
        """

        if not service:
            return self._empty_summary(service)

        with self._lock:
            self._prune_locked(now)
            cutoff = now - self.window_seconds
            observations = [
                observation
                for observation in self._observations
                if cutoff <= observation.deadline <= now
                and observation.root_service == service
                and observation.root_kind == SERVER_KIND
                and observation.duration_ns is not None
            ]

        requests = len(observations)
        slow = [
            observation
            for observation in observations
            if observation.duration_ns > self.threshold_ns
        ]
        slow.sort(
            key=lambda observation: (
                -observation.duration_ns,
                observation.deadline,
                observation.trace_id,
            )
        )

        sample = None
        if version_lookup is not None:
            for observation in slow:
                if observation.version is None:
                    continue
                current = version_lookup(observation.trace_id)
                if current is not None and int(current) == observation.version:
                    sample = {
                        "traceId": observation.trace_id,
                        "version": observation.version,
                        "durationNs": observation.duration_ns,
                        "rootName": observation.root_name,
                        "url": (
                            f"/traces/{observation.trace_id}"
                            f"?sampleVersion={observation.version}"
                        ),
                    }
                    break

        return {
            "service": service,
            "windowSeconds": self.window_seconds,
            "thresholdNs": self.threshold_ns,
            "requests": requests,
            "slowRequests": len(slow),
            "slowRatio": (len(slow) / requests) if requests else 0.0,
            "sample": sample,
        }

    def _empty_summary(self, service: str) -> dict:
        return {
            "service": service,
            "windowSeconds": self.window_seconds,
            "thresholdNs": self.threshold_ns,
            "requests": 0,
            "slowRequests": 0,
            "slowRatio": 0.0,
            "sample": None,
        }


def _as_int(value) -> Optional[int]:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None
