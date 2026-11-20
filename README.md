# OTLP Tail Sampler

A FastAPI + SQLite tail-sampling collector for OTLP/HTTP JSON traces. It keeps a
trace only when an ERROR span arrives during that trace's two-second collection
window, then archives the whole trace and exposes it on a small web UI.

## The rule that matters

A successful root span can be exported long before the failing child span shows
up. This service therefore cannot decide on the first span:

1. The first span of a trace opens a **2 second window** and takes one of 16
   trace slots.
2. Spans are grouped by `traceId`, de-duplicated by `spanId`, and capped at 64
   distinct spans per trace.
3. When the window closes the trace is decided:
   - **no ERROR span → dropped**, the slot is released immediately;
   - **at least one ERROR span → the entire trace is written to SQLite** in one
     transaction, and the slot is released only after the commit succeeds.
4. Spans for a trace whose window has closed are rejected, even if the trace is
   still waiting to be written.
5. At 16 occupied slots only *new* trace ids are refused; traces already
   admitted keep collecting until their own window closes.

Slots count both open traces and error traces that have expired but not yet
been committed, so the number of traces occupying the budget never exceeds the
configured capacity.

### Partial success

A rejected span never poisons the rest of the batch. Valid, in-window spans are
stored normally and the OTLP response reports the rejection count:

```json
{
  "partialSuccess": {
    "rejectedSpans": 2,
    "acceptedSpans": 5,
    "errorMessage": "rejected 2 span(s): capacity=1, window_closed=1"
  }
}
```

Rejection reasons: `capacity`, `window_closed`, `span_limit`, `invalid_span`.
A fully accepted export returns `{}` per the OTLP spec.

### Pause / resume

Archiving can be paused from the page or via `POST /api/archive/pause`. Traces
that expire while paused keep exactly the spans they held at expiry (later spans
are still refused), stay in memory, and stay invisible on the page. When
archiving resumes — or when a failed SQLite write later succeeds — every pending
trace is written automatically. Write failures use exponential backoff (max
30s) and never lose the expired content.

## Run with Docker Compose

```bash
docker compose up --build
# open http://localhost:8000
```

Data is persisted in the `sampler-data` volume. Environment overrides can be
set in a `.env` file next to `docker-compose.yml`:

| Variable | Default | Meaning |
| --- | --- | --- |
| `PORT` | `8000` | host port |
| `SAMPLE_WINDOW_SECONDS` | `2` | collection window per trace |
| `MAX_ACTIVE_TRACES` | `16` | traces occupying slots |
| `MAX_SPANS_PER_TRACE` | `64` | distinct spans kept per trace |
| `DB_PATH` | `/data/traces.db` | SQLite file (container) |
| `LOG_LEVEL` | `INFO` | log level |
| `STATS_WINDOW_SECONDS` | `600` | slow-request lookback window |
| `SLOW_THRESHOLD_MS` | `500` | a root SERVER span slower than this is "slow" |

## Run locally

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --reload
pytest -q
```

## Sending traces

```bash
curl -s http://localhost:8000/v1/traces \
  -H 'Content-Type: application/json' \
  -d '{
    "resourceSpans": [{
      "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
      "scopeSpans": [{"scope": {"name": "demo"}, "spans": [{
        "traceId": "0123456789abcdef0123456789abcdef",
        "spanId": "0123456789abcdef",
        "name": "POST /checkout",
        "kind": 2,
        "startTimeUnixNano": "1700000000000000000",
        "endTimeUnixNano": "1700000000500000000",
        "status": {"code": 2, "message": "payment declined"}
      }]}]
    }]
  }'
```

Only OTLP/HTTP JSON is decoded; protobuf exports receive HTTP 415.

## HTTP endpoints

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/v1/traces` | OTLP/HTTP JSON export |
| `GET` | `/` | overview: status, archived traces, pause/resume |
| `GET` | `/traces/{traceId}` | every archived span of one trace |
| `GET` | `/api/status` | sampler state and counters |
| `GET` | `/api/traces` | archived traces (`limit`, `offset`) |
| `GET` | `/api/traces/{traceId}` | archived trace as JSON |
| `POST` | `/api/archive/pause` · `/api/archive/resume` | pause / resume archiving |
| `GET` | `/api/slow-requests?service=NAME` | slow-request stats for one service |
| `GET` | `/api/slow-requests/services` | services with closed windows in the horizon |
| `GET` | `/healthz` | liveness |

## Slow-request statistics

Pick a `service.name` on the home page to see how many requests the service
served in the ten minutes ending now, how many of them took longer than 500 ms,
and what share that is.

A **request** is one closed collection window whose earliest-admitted rootless
span is a `SERVER` span of that service with both timestamps present and
`end >= start`. The window's deadline is the moment it is counted, so a window
is attributed to the ten minutes by when it closed, not by span timestamps.

Counts are recorded once when the window closes, before any archive write is
attempted. A window that is discarded for having no ERROR span still counts,
and pausing archiving, a failed SQLite write or a retry never changes a count.
Only the sample is tied to the archive: candidates are sorted by duration
descending, then by earlier deadline, then by ascending trace id, and the first
candidate whose committed archive version still matches the window that
produced it becomes the sample link. Only these slow candidates are looked up
in the archive.

If the same `traceId` is archived again later (its archive version bumps), the
old sample link opens an "expired sample" page instead of the newer content.
When no candidate has a committed archive, the page says there is no sample.
All statistics live in memory and start empty when the process restarts; only
the archive itself is persisted.

## Layout

```
app/otlp.py      OTLP/HTTP JSON parsing and response shaping
app/sampler.py   window/slot state machine, dedupe, cap, pause, retry
app/storage.py   transactional SQLite archive
app/slow.py      rolling slow-request statistics over closed windows
app/main.py      FastAPI app factory, routes, templates
tests/           sampler, archive and HTTP-level tests
```
