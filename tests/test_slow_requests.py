from __future__ import annotations

import json
import os
import sys

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.main import create_app  # noqa: E402
from app.slow import SlowRequestStats  # noqa: E402
from app.storage import ArchiveStore  # noqa: E402


def tid(n: int) -> str:
    return f"{n:032x}"


def sid(n: int) -> str:
    return f"{n:016x}"


def otlp_payload(spans) -> dict:
    groups: dict[tuple, list] = {}
    for item in spans:
        key = (item.get("service", "checkout"), "test")
        span = {
            "traceId": item["trace"],
            "spanId": item["span"],
            "name": item.get("name", "op"),
            "kind": item.get("kind", 2),
            "startTimeUnixNano": str(item.get("start", 0)),
            "status": item.get("status", {"code": 1}),
        }
        if item.get("end", 1_700_000_000_500_000_000) is not None:
            span["endTimeUnixNano"] = str(
                item.get("end", 1_700_000_000_500_000_000)
            )
        if item.get("parent"):
            span["parentSpanId"] = item["parent"]
        groups.setdefault(key, []).append(span)
    return {
        "resourceSpans": [
            {
                "resource": {
                    "attributes": [
                        {"key": "service.name", "value": {"stringValue": service}}
                    ]
                },
                "scopeSpans": [{"scope": {"name": "test"}, "spans": group}],
            }
            for (service, _), group in groups.items()
        ]
    }


class Clock:
    def __init__(self) -> None:
        self.now = 5000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture()
def clock():
    return Clock()


@pytest.fixture()
def client(tmp_path, clock):
    app = create_app(
        str(tmp_path / "traces.db"),
        window_seconds=2.0,
        capacity=16,
        max_spans_per_trace=64,
        start_sampler_thread=False,
        clock=clock,
    )
    with TestClient(app) as test_client:
        test_client.app_state = app.state
        yield test_client


def post(client, spans):
    return client.post(
        "/v1/traces",
        content=json.dumps(otlp_payload(spans)),
        headers={"content-type": "application/json"},
    )


def close_window(client, clock):
    clock.advance(2.0)
    client.app_state.sampler.tick()


def stats(client, service="checkout"):
    return client.get("/api/slow-requests", params={"service": service}).json()


def test_counts_requests_and_slow_share(client, clock):
    # 400 ms fast root, 800 ms slow root, 500 ms exactly (not slow: > 500).
    # Only the slow one carries an ERROR span, so only it gets archived.
    post(client, [
        {"trace": tid(1), "span": sid(1), "start": 0, "end": 400_000_000},
    ])
    post(client, [
        {"trace": tid(2), "span": sid(1), "start": 0, "end": 800_000_000,
         "status": {"code": 2}},
    ])
    post(client, [
        {"trace": tid(3), "span": sid(1), "start": 0, "end": 500_000_000},
    ])
    close_window(client, clock)
    body = stats(client)
    assert body["requests"] == 3
    assert body["slowRequests"] == 1
    assert body["slowRatio"] == pytest.approx(1 / 3)
    assert body["sample"]["traceId"] == tid(2)


def test_non_server_root_is_not_a_request(client, clock):
    post(client, [
        {"trace": tid(1), "span": sid(1), "kind": 3, "end": 900_000_000},
    ])
    post(client, [
        {"trace": tid(2), "span": sid(1), "parent": sid(9), "end": 900_000_000},
    ])
    close_window(client, clock)
    body = stats(client)
    assert body["requests"] == 0
    assert body["sample"] is None


def test_missing_or_reversed_timestamps_are_not_counted(client, clock):
    post(client, [
        {"trace": tid(1), "span": sid(1), "start": 900_000_000, "end": 0},
    ])
    payload = otlp_payload([{"trace": tid(2), "span": sid(1)}])
    payload["resourceSpans"][0]["scopeSpans"][0]["spans"][0].pop("endTimeUnixNano")
    client.post("/v1/traces", content=json.dumps(payload),
                headers={"content-type": "application/json"})
    close_window(client, clock)
    body = stats(client)
    assert body["requests"] == 0
    assert body["sample"] is None


def test_propagation_parent_not_counted_but_present_in_link(client, clock):
    post(client, [
        {"trace": tid(1), "span": sid(1), "name": "front", "end": 900_000_000},
        {"trace": tid(1), "span": sid(2), "parent": sid(1), "name": "child",
         "service": "checkout", "end": 900_000_000,
         "status": {"code": 2}},
    ])
    close_window(client, clock)
    body = stats(client)
    # The rootless span is the SERVER "front"; the child is not a request.
    assert body["requests"] == 1
    assert body["sample"]["traceId"] == tid(1)
    assert body["sample"]["url"].startswith(f"/traces/{tid(1)}?sampleVersion=")
    # Following the link shows the whole chain, including the child.
    detail = client.get(body["sample"]["url"])
    assert detail.status_code == 200
    assert "front" in detail.text and "child" in detail.text


def test_only_windows_inside_last_ten_minutes_count(client, clock):
    post(client, [{"trace": tid(1), "span": sid(1), "end": 900_000_000}])
    close_window(client, clock)
    assert stats(client)["requests"] == 1
    clock.advance(601)
    body = stats(client)
    assert body["requests"] == 0


def test_counts_survive_discard_error_and_pause_and_write_failure(client, clock):
    # Discarded windows still count; ERROR windows count too.
    post(client, [{"trace": tid(1), "span": sid(1), "end": 900_000_000}])
    post(client, [{"trace": tid(2), "span": sid(1), "end": 900_000_000,
                   "status": {"code": 2}}])
    close_window(client, clock)
    body = stats(client)
    assert body["requests"] == 2

    # Pausing between expiry and write must not change counts.
    client.post("/api/archive/pause")
    post(client, [{"trace": tid(3), "span": sid(1), "end": 900_000_000}])
    close_window(client, clock)
    assert stats(client)["requests"] == 3
    client.post("/api/archive/resume")
    assert stats(client)["requests"] == 3


def test_sample_skips_uncommitted_but_counts(client, clock):
    # Pause so the window is observed but never archived.
    client.post("/api/archive/pause")
    post(client, [{"trace": tid(1), "span": sid(1), "end": 900_000_000,
                   "status": {"code": 2}}])
    close_window(client, clock)
    body = stats(client)
    assert body["slowRequests"] == 1
    assert body["sample"] is None  # no committed archive yet

    client.post("/api/archive/resume")
    body = stats(client)
    assert body["sample"]["traceId"] == tid(1)


def test_candidate_order_by_duration_then_deadline_then_trace(client, clock):
    error = {"status": {"code": 2}}
    # Same duration, different deadline -> earlier deadline wins.
    post(client, [{"trace": tid(1), "span": sid(1), "end": 900_000_000, **error}])
    close_window(client, clock)
    post(client, [{"trace": tid(2), "span": sid(1), "end": 900_000_000, **error}])
    close_window(client, clock)
    assert stats(client)["sample"]["traceId"] == tid(1)

    # Same duration and deadline -> ascending traceId wins.
    post(client, [{"trace": tid(4), "span": sid(1), "end": 900_000_000, **error}])
    post(client, [{"trace": tid(3), "span": sid(1), "end": 900_000_000, **error}])
    close_window(client, clock)
    assert stats(client)["sample"]["traceId"] == tid(1)

    # A slower candidate outranks the earlier, shorter one.
    post(client, [{"trace": tid(5), "span": sid(1), "end": 990_000_000, **error}])
    close_window(client, clock)
    assert stats(client)["sample"]["traceId"] == tid(5)


def test_rearchived_trace_makes_sample_link_stale(client, clock):
    error = {"status": {"code": 2}}
    post(client, [{"trace": tid(1), "span": sid(1), "end": 900_000_000, **error}])
    close_window(client, clock)
    body = stats(client)
    url = body["sample"]["url"]
    assert client.get(url).status_code == 200

    # After the closed-id retention the same trace id can be admitted and
    # archived again, which bumps its archive version.
    clock.advance(303)
    post(client, [{"trace": tid(1), "span": sid(2), "end": 900_000_000, **error}])
    clock.advance(2)
    client.app_state.sampler.tick()
    assert client.app_state.store.archive_version_of(tid(1)) == 2

    stale = client.get(url)
    assert stale.status_code == 404
    assert "expired" in stale.text.lower()


def test_no_sample_message(client, clock):
    post(client, [{"trace": tid(1), "span": sid(1), "end": 100_000_000}])
    close_window(client, clock)
    html = client.get("/", params={"service": "checkout"}).text
    assert "no slow request has a committed archive" in html


def test_restart_starts_empty(tmp_path, clock):
    first = create_app(str(tmp_path / "traces.db"), start_sampler_thread=False, clock=clock)
    with TestClient(first) as c:
        c.app_state = first.state
        post(c, [{"trace": tid(1), "span": sid(1), "end": 900_000_000}])
        close_window(c, clock)
        assert stats(c)["requests"] == 1

    second = create_app(str(tmp_path / "traces.db"), start_sampler_thread=False, clock=clock)
    with TestClient(second) as c:
        c.app_state = second.state
        assert stats(c)["requests"] == 0


def test_absent_service_counts_are_zero(client, clock):
    body = stats(client, "nope")
    assert body["requests"] == 0
    assert body["slowRequests"] == 0
    assert body["slowRatio"] == 0.0
    assert body["sample"] is None


def test_api_slow_requires_service(client):
    assert client.get("/api/slow-requests").status_code == 422
    assert client.get("/api/slow-requests", params={"service": "  "}).status_code == 400


def test_version_bumped_on_rewrite(tmp_path):
    store = ArchiveStore(str(tmp_path / "db.sqlite"))
    from app.models import SpanRecord

    def span(sid_):
        return SpanRecord(
            trace_id=tid(1), span_id=sid_, parent_span_id=None, name="x",
            kind="SERVER", status_code="OK", status_message="", is_error=False,
            start_time_ns="0", end_time_ns="1", duration_ns=1,
            service_name="checkout", event_count=0, link_count=0,
            resource_json="{}", scope_json="{}", attributes_json="{}",
            raw_json="{}",
        )

    assert store.write_trace(tid(1), [span(sid(1))]) == 1
    assert store.write_trace(tid(1), [span(sid(2))]) == 2
    assert store.archive_version_of(tid(1)) == 2
    assert store.archive_version_of(tid(9)) is None
    store.close()


def test_earliest_admitted_rootless_span_is_the_candidate(client, clock):
    # A later POST span becomes the rootless candidate only if it was admitted
    # first; a rootless span admitted later must not replace it.
    post(client, [
        {"trace": tid(1), "span": sid(1), "name": "late-root", "end": 990_000_000,
         "status": {"code": 2}},
        {"trace": tid(1), "span": sid(2), "parent": sid(9), "end": 100_000_000},
    ])
    close_window(client, clock)
    body = stats(client)
    assert body["requests"] == 1
    assert body["sample"]["rootName"] == "late-root"

    # When the first admitted span is childless (has a parent) it is skipped
    # and the earliest rootless span among the rest is used.
    post(client, [
        {"trace": tid(2), "span": sid(1), "parent": sid(9), "end": 990_000_000,
         "status": {"code": 2}},
        {"trace": tid(2), "span": sid(2), "name": "root", "end": 700_000_000,
         "status": {"code": 2}},
    ])
    close_window(client, clock)
    body = stats(client, )
    # tid(2) is slower than tid(1) only at the rootless level (700ms) -> no.
    # It is still a request, just not the slowest sample.
    assert body["requests"] == 2
    assert body["sample"]["traceId"] == tid(1)


def test_window_counted_once_even_if_tick_runs_again(client, clock):
    post(client, [{"trace": tid(1), "span": sid(1), "end": 900_000_000}])
    clock.advance(2.0)
    for _ in range(5):
        client.app_state.sampler.tick()
    assert stats(client)["requests"] == 1


def test_write_failure_and_retry_do_not_change_counts(client, clock):
    trace = tid(1)
    post(client, [{"trace": trace, "span": sid(1), "end": 900_000_000,
                   "status": {"code": 2}}])
    real_write = client.app_state.store.write_trace
    calls = {"n": 0}

    def flaky(trace_id, spans):
        calls["n"] += 1
        if calls["n"] < 3:
            raise RuntimeError("disk full")
        return real_write(trace_id, spans)

    client.app_state.store.write_trace = flaky
    try:
        close_window(client, clock)
        body = stats(client)
        assert body["requests"] == 1 and body["slowRequests"] == 1
        assert body["sample"] is None  # not committed yet
        for _ in range(4):
            clock.advance(31)
            client.app_state.sampler.tick()
        assert calls["n"] >= 3
        body = stats(client)
        assert body["requests"] == 1 and body["slowRequests"] == 1
        assert body["sample"]["traceId"] == trace
    finally:
        client.app_state.store.write_trace = real_write


def test_only_slow_candidates_are_looked_up(client, clock):
    post(client, [{"trace": tid(1), "span": sid(1), "end": 100_000_000,
                   "status": {"code": 2}}])
    close_window(client, clock)
    lookups = []
    real = client.app_state.store.archive_version_of
    client.app_state.store.archive_version_of = lambda t: lookups.append(t) or real(t)
    try:
        body = stats(client)
        assert body["requests"] == 1 and body["slowRequests"] == 0
        assert lookups == []
    finally:
        client.app_state.store.archive_version_of = real


def test_statistics_use_closed_windows_only(client, clock):
    post(client, [{"trace": tid(1), "span": sid(1), "end": 900_000_000}])
    # The window is still open: nothing is counted yet.
    assert stats(client)["requests"] == 0
    close_window(client, clock)
    assert stats(client)["requests"] == 1


def test_selected_service_without_requests_shows_message(client, clock):
    html = client.get("/", params={"service": "nobody"}).text
    assert "No completed SERVER requests for" in html
    assert "<strong>nobody</strong>" in html


def test_services_endpoint_lists_only_countable_services(client, clock):
    post(client, [{"trace": tid(1), "span": sid(1), "kind": 3, "end": 900_000_000}])
    post(client, [{"trace": tid(2), "span": sid(1), "end": 900_000_000,
                   "service": "checkout"}])
    close_window(client, clock)
    body = client.get("/api/slow-requests/services").json()
    assert body == {"services": ["checkout"]}
