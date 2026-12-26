"""Small, local-only reply cache. No disk, upstream headers or chat history."""
import asyncio
import json
import secrets
import time
from collections import OrderedDict
from contextvars import Context
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response
from fastapi.responses import JSONResponse

from auth import get_api_key
from models import TEXT_TOOLS
import config

router = APIRouter(prefix="/v1/replies")
LOCAL = {"localhost", "127.0.0.1", "::1"}
TTL = 600
LIMIT = 3
MAX_BYTES = 128 * 1024
NO_STORE = {"Cache-Control": "no-store"}


def enabled(request):
    return (config.REPLY_CACHE and not config.HUGGINGFACE and request.client
            and request.client.host in LOCAL)


def check_local(request):
    origin = request.headers.get("origin")
    try:
        local_origin = not origin or urlsplit(origin).hostname in LOCAL
    except ValueError:
        local_origin = False
    if not enabled(request) or not local_origin:
        raise HTTPException(403, "Local reply recovery only")


class Capture:
    def __init__(self, record, token, reader, payload):
        self.id = secrets.token_hex(12)
        self.model = record.model
        self.time = record.time
        self.token = token
        self.reader = reader
        self.data = bytearray()
        self.tool = None
        self.expected_tool = payload.text_output_tool() if reader else None
        self.text_only = payload.n in (None, 1)
        self.clipped = self.detached = self.stopped = False
        self.cancel = self.timer = None

    def stop(self):
        self.stopped = True
        self.data.clear()
        if self.cancel:
            self.cancel()

    def disconnect(self):
        if not self.token or self.stopped or not self.cancel:
            return False
        if not self.detached:
            self.detached = True
            self.timer = asyncio.get_running_loop().call_later(TTL, self.stop, context=Context())
        return True

    def append(self, text):
        if self.stopped or not isinstance(text, str) or not text or self.clipped:
            return
        room = MAX_BYTES - len(self.data)
        fragment = text[:room].encode("utf-8", "replace")
        self.data.extend(fragment[:room])
        self.clipped = len(text) > room or len(fragment) > room

    def observe(self, delta):
        # Only visible assistant text and the two known single-content tools.
        calls = delta.get("tool_calls") or []
        if (delta.get("function_call") or delta.get("images") or delta.get("audio")
                or not isinstance(delta.get("content") or "", str)
                or (delta.get("content") and (calls or self.tool))):
            self.text_only = False
        for call in calls:
            if call.get("index", 0) != 0:
                self.text_only = False
                continue
            fn = call.get("function") or {}
            name = fn.get("name")
            # Only the initial frame can open a call. Later frames may only
            # continue its argument string, never start another call.
            if (call.get("type", "function") != "function" or not self.expected_tool
                    or (not self.tool and (name != self.expected_tool or self.data))
                    or (self.tool and (name or call.get("id")))
                    or not isinstance(fn.get("arguments", ""), str)):
                self.text_only = False
            if isinstance(name, str) and name in TEXT_TOOLS and not self.tool:
                self.tool = name
                self.data.clear()
                self.clipped = False
            if self.tool and (name or self.tool) == self.tool:
                self.append(fn.get("arguments"))
        if not self.tool:
            self.append(delta.get("content"))

    def finalize(self):
        # Trim only incomplete UTF-8 at the byte cap. Never expose raw tool JSON.
        if self.clipped:
            self.data = self.data.decode("utf-8", "ignore").encode()
        if self.tool:
            try:
                args = json.loads(self.data)
                content = args.get("content")
                if list(args) != ["content"]:
                    self.text_only = False
            except (ValueError, AttributeError, RecursionError):
                self.text_only = False
                content = None
                if self.data.startswith((b'{"content":"', b'{"content": "')):
                    # A truncated tool string can end within a JSON escape.
                    for trim in range(7):
                        try:
                            content = json.loads(self.data[:len(self.data)-trim] + b'"}')["content"]
                            self.clipped = True
                            break
                        except (ValueError, KeyError, TypeError, RecursionError):
                            pass
            self.data = content.encode("utf-8", "replace") if isinstance(content, str) else b""
        else:
            self.data = bytes(self.data)


class Store:
    def __init__(self):
        self.pending = OrderedDict()
        self.active = {}
        self.saved = OrderedDict()

    def prepare(self, origin=None):
        # A one-use capability can only stop its own request, never read a reply.
        token = secrets.token_hex(32)
        reader = (origin, secrets.token_hex(32)) if origin else None
        self.pending[token] = (time.monotonic() + 60, reader)
        if len(self.pending) > 32:
            self.pending.popitem(last=False)
        return token, reader

    def begin(self, request, record, payload):
        if not enabled(request):
            return
        token = request.headers.get("x-vertex-run") if payload.stream else None
        reader = None
        if token:
            expiry, reader = self.pending.pop(token, (None, None))
            if expiry == 0:
                raise HTTPException(499, "Generation stopped")
            if not expiry or expiry < time.monotonic():
                token = reader = None
        if len(self.active) >= LIMIT:
            return
        record.capture = item = Capture(record, token, reader, payload)
        self.active[item.id] = item

    def finish(self, item, status):
        if self.active.pop(item.id, None) is None:
            return  # Already sealed at the SSE terminator.
        item.cancel = None
        if item.timer:
            item.timer.cancel()
        if item.stopped or not item.data or status not in ("ok", "length", "stream_disconnect", "stream_429"):
            item.data.clear()
            return
        item.finalize()
        if not item.data:
            return
        if len(self.saved) >= LIMIT:
            self.remove(next(iter(self.saved)))
        item.status = status
        item.expires = time.monotonic() + TTL
        self.saved[item.id] = item
        # Do not retain a request context or a reply in the timer arguments.
        item.timer = asyncio.get_running_loop().call_later(TTL, self.remove, item.id, context=Context())

    def remove(self, item_id):
        item = self.saved.pop(item_id, None)
        if item:
            item.timer.cancel()
            item.data = b""

    def summaries(self):
        now = time.monotonic()
        result = []
        for item in reversed(list(self.saved.values())):
            if item.expires <= now:
                self.remove(item.id)
                continue
            result.append(dict(id=item.id, model=item.model, time=item.time, status=item.status,
                               detached=item.detached, clipped=item.clipped, bytes=len(item.data),
                               remaining_ms=int((item.expires - now) * 1000)))
        return result

    def stop_token(self, token):
        if token in self.pending:
            self.pending[token] = (0, None)  # Stop arrived before the Tavern backend forwarded the request.
            return "stopped"
        for item in self.active.values():
            if token == item.token:
                item.stop()
                return "stopped"
        for item in self.saved.values():
            if token == item.token and item.expires > time.monotonic():
                return "completed"


store = Store()


@router.post("/prepare")
async def prepare(request: Request):
    check_local(request)
    token, reader = store.prepare(request.headers.get("origin"))
    payload = {"vertex_run": token}
    if reader:
        # This ticket stays in the originating browser. The Tavern backend
        # receives only the stop token, which cannot be used to read replies.
        payload["vertex_read"] = reader[1]
    return JSONResponse(payload, headers=NO_STORE)


def lookup(request, ticket, include_text):
    check_local(request)
    reader = (request.headers.get("origin"), ticket)
    for item in store.saved.values():
        if item.reader == reader and item.expires > time.monotonic():
            result = dict(status=item.status, clipped=item.clipped,
                          can_resume=item.text_only and not item.clipped and item.status in ("ok", "length"))
            if item.tool:
                result["text_tool"] = True
            if include_text:
                result.update(text=item.data.decode(), model=item.model)
            return JSONResponse(result, headers=NO_STORE)
    if any(item.reader == reader and not item.stopped for item in store.active.values()):
        return Response(status_code=202, headers=NO_STORE)
    raise HTTPException(404, "Reply not available")


@router.post("/status")
async def status(request: Request, x_vertex_read: str = Header(..., min_length=64, max_length=64)):
    return lookup(request, x_vertex_read, False)


@router.post("/recover")
async def recover(request: Request, x_vertex_read: str = Header(..., min_length=64, max_length=64)):
    return lookup(request, x_vertex_read, True)


@router.post("/stop")
async def stop(request: Request, x_vertex_run: str = Header(..., min_length=64, max_length=64)):
    check_local(request)
    state = store.stop_token(x_vertex_run)
    if not state:
        raise HTTPException(404, "Unknown generation")
    if state == "completed":
        return JSONResponse({"status": state}, headers=NO_STORE)
    return Response(status_code=204, headers=NO_STORE)


@router.get("/{item_id}")
async def read_reply(item_id: str, request: Request, key=Depends(get_api_key)):
    check_local(request)
    item = store.saved.get(item_id)
    if not item or item.expires <= time.monotonic():
        store.remove(item_id)
        raise HTTPException(404, "Reply expired")
    return Response(item.data, media_type="text/plain", headers={**NO_STORE, "X-Content-Type-Options": "nosniff"})


@router.delete("/{item_id}")
async def discard(item_id: str, request: Request, key=Depends(get_api_key)):
    check_local(request)
    item = store.active.get(item_id)
    if item and item.detached:
        item.stop()
    else:
        store.remove(item_id)
    return Response(status_code=204, headers=NO_STORE)
