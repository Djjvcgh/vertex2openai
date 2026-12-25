"""Bounded, per-process request history. Never keep prompts, output, headers or error text."""
import asyncio
import json
import logging
import os
import time
from collections import deque
from contextvars import ContextVar
from pathlib import Path

from fastapi import APIRouter, Depends
from fastapi.responses import FileResponse, JSONResponse

from auth import get_api_key

LIMIT = 200
current = ContextVar("chat_stats", default=None)
router = APIRouter()
log = logging.getLogger(__name__)


class History:
    def __init__(self, path=None):
        self.path = Path(path) if path else None
        self.rows = deque(maxlen=LIMIT)
        self.active = set()
        self.revision = str(time.time_ns())
        self.writes = 0
        if self.path and self.path.exists():
            try:
                with self.path.open(encoding="utf-8") as src:
                    for line in src:
                        self.writes += 1
                        try:
                            row = json.loads(line)
                            if not isinstance(row, dict):
                                continue
                            row.setdefault("disconnects", 0)
                            if set(row) == Record.fields:
                                self.rows.append(row)
                        except ValueError:
                            continue
            except (OSError, UnicodeError):
                self.path = None
                log.warning("Cannot read metrics history, using memory only")

    def finish(self, record, status):
        self.active.discard(record)
        row = record.snapshot(status)
        self.rows.append(row)
        self.revision = str(time.time_ns())
        if not self.path:
            return
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            # Append a small line per request. Compact every 200 requests.
            if self.writes >= LIMIT * 2:
                tmp = self.path.with_suffix(".tmp")
                with tmp.open("w", encoding="utf-8") as out:
                    for entry in self.rows:
                        out.write(json.dumps(entry) + "\n")
                tmp.replace(self.path)
                self.writes = len(self.rows)
            else:
                with self.path.open("a", encoding="utf-8") as out:
                    out.write(json.dumps(row) + "\n")
                self.writes += 1
        except OSError:
            self.path = None
            log.warning("Cannot write metrics history, using memory only")


class Record:
    fields = {"time", "model", "status", "first", "elapsed", "tokens", "limits", "attempts", "wait", "disconnects"}

    def __init__(self):
        self.start = time.monotonic()
        self.end = None
        self.time = int(time.time() * 1000)
        self.model = None
        self.first = self.tokens = self.reason = None
        self.limits = self.attempts = self.disconnects = 0
        self.waited = 0
        self.wait_start = None
        self.round = 0
        self.round_limit = self.next_round = self.retry_at = self.wait_code = None
        self.tool = ""

    def begin_wait(self, next_round, delay, code):
        self.wait_start = time.monotonic()
        self.retry_at = self.wait_start + delay
        self.next_round = next_round
        self.wait_code = code

    def end_wait(self):
        self.waited += time.monotonic() - self.wait_start
        self.wait_start = self.next_round = self.retry_at = self.wait_code = None

    def snapshot(self, status=None):
        now = self.end or time.monotonic()
        waiting = self.wait_start is not None
        wait = self.waited + (now - self.wait_start if waiting else 0)
        row = dict(time=self.time, model=self.model, status=status or ("waiting" if waiting else "active"),
                    first=self.first, elapsed=round((now - self.start) * 1000), tokens=self.tokens,
                    limits=self.limits, attempts=self.attempts, wait=round(wait * 1000),
                    disconnects=self.disconnects)
        # Keep the persisted history schema compatible with earlier versions.
        if status is None and self.round_limit:
            row.update(round=self.round, round_limit=self.round_limit, next_round=self.next_round,
                       wait_code=self.wait_code,
                       delay_ms=round((self.retry_at - self.wait_start) * 1000) if waiting else None,
                       retry_in_ms=max(0, round((self.retry_at - now) * 1000)) if waiting else None)
        return row

    def usage(self, value):
        # Counts on streaming chunks are cumulative, not incremental.
        if type(value) is int and value > 0:
            self.tokens = max(self.tokens or 0, value)

    def observe(self, body):
        # Both streaming adapters emit exactly one complete SSE event per yield.
        if not body or body.startswith(b":") or body == b"data: [DONE]\n\n":
            return
        if self.first is not None and b'"finish_reason": null' in body and b'"usage"' not in body:
            return
        payload = json.loads(body[5:] if body.startswith(b"data:") else body)
        if payload.get("interrupted") == "upstream_disconnect":
            self.reason = "stream_disconnect"
            self.disconnects += 1
            return
        error = payload.get("error")
        if error:
            if isinstance(error, dict) and (str(error.get("code")) == "429"
                    or error.get("status") == "RESOURCE_EXHAUSTED" or error.get("type") == "rate_limit_error"):
                if self.reason != "rate_limit":
                    self.limits += 1
                self.reason = "rate_limit"
            elif isinstance(error, dict) and error.get("type") == "upstream_disconnect":
                self.reason = "disconnect"
            elif isinstance(error, dict) and error.get("type") == "content_filter":
                self.reason = "content_filter"
            else:
                self.reason = "error"
            return
        self.usage((payload.get("usage") or {}).get("total_tokens"))
        for choice in payload.get("choices") or []:
            finish = choice.get("finish_reason")
            if finish and self.reason is None:
                self.reason = finish
            if self.first is not None:
                continue
            delta = choice.get("delta") or choice.get("message") or {}
            text = delta.get("content")
            for call in delta.get("tool_calls") or []:
                fn = call.get("function") or {}
                self.tool = fn.get("name") or self.tool
                args = fn.get("arguments")
                if not args:
                    continue
                if self.tool in ("corridor_submit_story", "output_everything_here"):
                    if args.startswith("{"):
                        try:
                            text = json.loads(args).get("content")
                        except ValueError:
                            text = args.removeprefix('{"content":"')
                    else:
                        text = "" if args == '"}' else args
                else:
                    text = args
            if isinstance(text, str) and text.strip():
                self.first = round((time.monotonic() - self.start) * 1000)

    def outcome(self, code, complete):
        # The Tavern reader may disconnect immediately after receiving an SSE error.
        if self.reason == "rate_limit":
            return "stream_429" if self.first is not None else "429"
        if self.reason in ("stream_disconnect", "disconnect"):
            return self.reason
        if code == 502:
            return "disconnect"
        if code == 499 or not complete:
            return "cancelled"
        if code >= 400:
            return str(code)
        if self.reason == "length":
            return "length"
        if self.reason == "content_filter":
            return "blocked"
        if self.reason not in ("stop", "tool_calls", "function_call"):
            return "error"
        return "ok" if self.first is not None else "empty"


history = History(os.getenv("METRICS_PATH", str(Path.home() / ".vertex2openai" / "requests.jsonl")))


def gemini_usage(response):
    record = current.get()
    if record:
        record.usage(getattr(getattr(response, "usage_metadata", None), "total_token_count", None))


def openai_usage(payload):
    record = current.get()
    if record and isinstance(payload.get("usage"), dict):
        record.usage(payload["usage"].get("total_tokens"))


class ChatMetrics:
    """Pure ASGI so disconnects and streaming bodies count as one attempt by the user."""
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] != "/v1/chat/completions":
            return await self.app(scope, receive, send)
        record = Record()
        token = current.set(record)
        code, complete = 200, False

        async def measured_send(event):
            nonlocal code, complete
            if event["type"] == "http.response.start":
                code = event["status"]
            if event["type"] == "http.response.body" and record.model and code < 400:
                try:
                    record.observe(event.get("body", b""))
                except (ValueError, TypeError, AttributeError, RecursionError):
                    pass  # Unexpected payloads must never break delivery.
            await send(event)
            if event["type"] == "http.response.body" and not event.get("more_body"):
                complete = True
                record.end = time.monotonic()

        try:
            await self.app(scope, receive, measured_send)
        except (asyncio.CancelledError, OSError):
            complete = False
            raise
        except Exception:
            code, complete = 500, True
            raise
        finally:
            current.reset(token)
            if record.model:
                history.finish(record, record.outcome(code, complete))


def begin(model):
    record = current.get()
    if record:
        record.model = model[:100] or "unknown"
        history.active.add(record)
    return record


@router.get("/dashboard", include_in_schema=False)
async def dashboard():
    return FileResponse(Path(__file__).with_name("dashboard.html"), headers={
        "Cache-Control": "no-store", "X-Frame-Options": "DENY",
        "Content-Security-Policy": "default-src 'none'; connect-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; frame-ancestors 'none'; form-action 'none'",
    })


@router.get("/v1/stats")
async def stats(since: str = "", key=Depends(get_api_key)):
    payload = {"active": [r.snapshot() for r in sorted(history.active, key=lambda r: r.start)],
               "revision": history.revision, "limit": LIMIT, "persistent": bool(history.path)}
    if since != history.revision:
        payload["recent"] = list(reversed(history.rows))
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})
