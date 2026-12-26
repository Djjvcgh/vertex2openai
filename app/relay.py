"""Keep SSE alive while opening the upstream and while waiting for its next token."""
import asyncio
import errno
import json
import time
from contextlib import aclosing

import aiohttp
import anyio
import httpx
from fastapi.responses import Response, StreamingResponse

import config
import metrics
from diagnostics import GUIDE


def _notice(message):
    # SillyTavern recognizes a top-level message. Keep it out of model text,
    # tool arguments and the standard error field (which can abort a stream).
    return b"data: " + json.dumps({"choices": [], "message": message}).encode() + b"\n\n"


class IncompleteStream(ConnectionError):
    """The upstream ended without a terminal event."""


async def usage_tail(iterator):
    """After an explicit finish, allow one optional usage frame, never wait for EOF."""
    try:
        return await asyncio.wait_for(anext(iterator, None), 0.5)
    except Exception:
        # A transport error after the terminal frame cannot invalidate the reply.
        return None


def disconnected(exc):
    # Do not infer transport failures from HTTP 400/429, safety or tool errors.
    for _ in range(8):
        if exc is None:
            break
        if isinstance(exc, (IncompleteStream, aiohttp.ServerDisconnectedError,
                            aiohttp.ClientPayloadError, aiohttp.ServerTimeoutError,
                            asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError,
                            httpx.ReadError, httpx.ReadTimeout, httpx.RemoteProtocolError,
                            httpx.WriteError, httpx.ConnectTimeout)):
            return True
        if isinstance(exc, aiohttp.ClientOSError) and exc.errno in (errno.EPIPE, errno.ECONNRESET, errno.ECONNABORTED):
            return True
        exc = exc.__cause__
    return False


async def prime(response):
    """Keep non-visible prefixes private until a retry would duplicate output."""
    if not isinstance(response, StreamingResponse):
        return response
    source = response.body_iterator
    probe = metrics.Record()
    prefix = []
    try:
        async for event in source:
            if event.startswith(":"):
                continue
            probe.observe(event.encode())
            if probe.reason == "disconnect":
                raise IncompleteStream("Upstream closed before output")
            prefix.append(event)
            if probe.first is not None or probe.reason or event.startswith("data: [DONE]"):
                break
        else:
            raise IncompleteStream("Upstream closed before output")
    except BaseException:
        await source.aclose()
        raise

    async def deliver():
        async with aclosing(source):
            for event in prefix:
                yield event
            prefix.clear()
            try:
                async for event in source:
                    if event.startswith('data: {"error":') and json.loads(event[5:])["error"].get("type") == "upstream_disconnect":
                        raise IncompleteStream("Upstream ended before finish_reason")
                    yield event
            except Exception as exc:
                if not disconnected(exc):
                    raise
                if not probe.reason:
                    # A normal SSE terminator keeps the partial text in Tavern. No replay.
                    first = json.loads(event[5:])
                    terminal = {k: first[k] for k in ("id", "object", "created", "model") if k in first}
                    terminal["choices"] = [{"index": 0, "delta": {}, "finish_reason": "length"}]
                    terminal["interrupted"] = "upstream_disconnect"
                    if config.TAVERN_STREAM_ALERTS:
                        terminal["message"] = "。".join(GUIDE["stream_disconnect"])
                    yield f"data: {json.dumps(terminal)}\n\n"
                yield "data: [DONE]\n\n"

    response.body_iterator = deliver()
    return response


class LiveResponse(Response):
    """Delay HTTP 200 until the first SSE event, including an idle heartbeat.

    A single reader owns http.disconnect. Heartbeats never time out or cancel
    the pending upstream read. One send lock serializes writes with backpressure.
    """
    def __init__(self, open_response):
        super().__init__(media_type="text/event-stream")
        self.open_response = open_response

    async def __call__(self, scope, receive, send):
        interval = (config.FAKE_STREAMING_INTERVAL_SECONDS if config.FAKE_STREAMING_ENABLED
                    else config.SSE_HEARTBEAT_SECONDS)
        started = False
        finished = False
        last_send = time.monotonic()
        lock = asyncio.Lock()
        record = metrics.current.get()
        item = record.capture if record else None

        async def write(body, more=True):
            nonlocal started, last_send
            if not started:
                await send({"type": "http.response.start", "status": 200, "headers": [
                    (b"content-type", b"text/event-stream; charset=utf-8"),
                    (b"cache-control", b"no-cache, no-transform"), (b"x-accel-buffering", b"no"),
                ]})
                started = True
            await send({"type": "http.response.body", "body": body, "more_body": more})
            last_send = time.monotonic()

        async def heartbeat():
            notified = set()
            while True:
                await asyncio.sleep(max(0, last_send + interval - time.monotonic()))
                async with lock:
                    if finished:
                        return
                    if item and item.detached:
                        return
                    if time.monotonic() - last_send >= interval:
                        await write(b": keep-alive\n\n")
                        if not config.TAVERN_STREAM_ALERTS or not record or not record.wait_code:
                            continue
                        code = record.wait_code
                        if code in notified:
                            continue
                        if code == 502 and record.disconnects >= 2:
                            notice = f"已断连 {record.disconnects} 次，正在重连。若持续断开，可停止生成并更换代理节点。"
                        elif code in (429, 503, 504) and record.round >= 3:
                            notice = f"{GUIDE[str(code)][0]}。正在等待第 {record.next_round} 轮，仍会自动重试。"
                        else:
                            continue
                        notified.add(code)
                        await write(_notice(notice))

        async def watch_disconnect():
            while True:
                if (await receive())["type"] == "http.disconnect":
                    if not finished and not (item and item.disconnect()):
                        tasks.cancel_scope.cancel()
                    return

        async with anyio.create_task_group() as tasks:
            if item:
                item.cancel = tasks.cancel_scope.cancel
            tasks.start_soon(watch_disconnect)
            if interval > 0:
                tasks.start_soon(heartbeat)
            result = None
            try:
                result = await self.open_response()
                if isinstance(result, StreamingResponse):
                    async for event in result.body_iterator:
                        async with lock:
                            body = event.encode() if isinstance(event, str) else event
                            if config.TAVERN_STREAM_ALERTS and body == b"data: [DONE]\n\n" and record and not record.failure:
                                outcome = record.outcome(200, True)
                                if outcome in ("length", "blocked", "empty"):
                                    await write(_notice("。".join(GUIDE[outcome])))
                            await write(body)
                async with lock:
                    finished = True
                    if isinstance(result, StreamingResponse):
                        await write(b"", False)
                    elif started:
                        # HTTP headers already went out with a heartbeat.
                        if result.status_code == 429 and record and record.limits:
                            # The last failed attempt is already counted in the retry loop.
                            record.reason = "rate_limit"
                        await write(b"data: " + result.body + b"\n\n")
                        await write(b"data: [DONE]\n\n", False)
                    else:
                        await result(scope, receive, send)
            finally:
                tasks.cancel_scope.cancel()
                if isinstance(result, StreamingResponse):
                    with anyio.CancelScope(shield=True):
                        try:
                            await result.body_iterator.aclose()
                        finally:
                            if result.background:
                                await result.background()
        # The explicit stop can beat the client's socket close. End that HTTP
        # response as well, without sending a second set of headers.
        if item and item.stopped and not item.detached and not finished:
            try:
                if started:
                    await write(b"data: [DONE]\n\n", False)
                else:
                    await Response(status_code=499)(scope, receive, send)
            except OSError:
                pass
