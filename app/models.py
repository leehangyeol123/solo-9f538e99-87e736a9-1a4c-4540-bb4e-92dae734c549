"""Small value objects shared by the OTLP parser, sampler and archive store."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional


@dataclass(frozen=True)
class SpanRecord:
    """A validated OTLP span, ready to be put into an in-memory trace."""

    trace_id: str
    span_id: str
    parent_span_id: Optional[str]
    name: str
    kind: str
    status_code: str
    status_message: str
    is_error: bool
    start_time_ns: Optional[str]
    end_time_ns: Optional[str]
    duration_ns: Optional[int]
    service_name: Optional[str]
    event_count: int
    link_count: int
    resource_json: str
    scope_json: str
    attributes_json: str
    raw_json: str
    seq: int = 0


@dataclass
class ActiveTrace:
    """A trace whose two second collection window is still open."""

    trace_id: str
    deadline: float
    first_seen: float
    spans: dict[str, SpanRecord] = field(default_factory=dict)
    has_error: bool = False
    next_seq: int = 0


@dataclass
class PendingArchive:
    """A complete trace retained because archiving is paused or failed."""

    trace_id: str
    spans: list[SpanRecord]
    expired_at: float
    # Collection-window deadline, used to tie the committed archive to the
    # slow-request statistic recorded when the window closed.
    deadline: float = 0.0
    attempts: int = 0
    last_error: Optional[str] = None


@dataclass
class WindowObservation:
    """What one closed collection window contributes to the slow-request stats.

    An observation is recorded exactly once, when the window closes, so
    dropping the trace (no ERROR span), pausing archiving, a failed write or a
    retry can never change the counts.  ``version`` is filled in only after the
    matching archive commit succeeds and is used to tell whether a sample link
    still points at the archive produced by *this* window.
    """

    trace_id: str
    deadline: float
    root_service: Optional[str]
    root_kind: Optional[str]
    root_name: Optional[str]
    root_start_ns: Optional[int]
    root_end_ns: Optional[int]
    version: Optional[int] = None

    @property
    def duration_ns(self) -> Optional[int]:
        """Root-span duration, or ``None`` when the timestamps are unusable."""

        if self.root_start_ns is None or self.root_end_ns is None:
            return None
        if self.root_end_ns < self.root_start_ns:
            return None
        return self.root_end_ns - self.root_start_ns


@dataclass
class IngestResult:
    accepted: int = 0
    rejected: int = 0
    duplicates: int = 0
    accepted_new: int = 0
    reasons: dict[str, int] = field(default_factory=dict)

    def reject(self, reason: str) -> None:
        self.rejected += 1
        self.reasons[reason] = self.reasons.get(reason, 0) + 1
