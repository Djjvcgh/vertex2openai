import asyncio
import json
import socket
import ssl
import sys
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import httpx
import aiohttp
from google.genai import errors, types

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))
import auth
import config
import limits
import metrics
import openai_handler
import recovery
from main import app
from routes import chat_api


def limited(delay=None):
    err = ValueError("429 RESOURCE_EXHAUSTED")
    err.response = SimpleNamespace(headers={"Retry-After": delay} if delay else {})
    return err


def client_for(*parts):
    async def stream(**_):
        async def generate():
            for item in parts:
                if isinstance(item, Exception):
                    raise item
                yield types.GenerateContentResponse.model_validate(item)
        return generate()
    models = SimpleNamespace(generate_content_stream=stream,
                             generate_content=AsyncMock(return_value=types.GenerateContentResponse.model_validate(parts[0])))
    return SimpleNamespace(aio=SimpleNamespace(models=models, aclose=AsyncMock()), close=Mock())


def event(part, finish=None, count=None):
    data = {"candidates": [{"content": {"parts": [part]}, "finishReason": finish}]}
    if count:
        data["usageMetadata"] = {"totalTokenCount": count}
    return data


class MonitorFixture(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.history = metrics.History()
        for module, attr, value in (
            (recovery, "store", recovery.Store()), (config, "REPLY_CACHE", True), (config, "HUGGINGFACE", False),
            (auth, "API_KEY", "test-secret"), (auth, "HUGGINGFACE", False),
            (metrics, "history", self.history), (config, "ROUNDROBIN", True),
            (config, "FAKE_STREAMING_ENABLED", False), (config, "RETRY_429_ROUNDS", 3),
            (config, "DISCONNECT_LIMIT", 3), (config, "TAVERN_STREAM_ALERTS", True),
            (config, "RETRY_429_MAX_DELAY_SECONDS", 15),
            (chat_api, "cooldowns", limits.Cooldowns()),
            (app.state.express_key_manager, "express_keys", ["private-key"]),
            (app.state.express_key_manager, "round_robin_index", 0),
        ):
            stack.enter_context(patch.object(module, attr, value))
        self.build = stack.enter_context(patch.object(chat_api, "_build_express_client"))
        self.http = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
        self.addAsyncCleanup(self.http.aclose)
        self.headers = {"Authorization": "Bearer test-secret"}

    async def chat(self, model="gemini-4-carbon", **options):
        payload = dict(model="[EXPRESS] " + model, messages=[dict(role="user", content="private-message")], stream=True)
        return await self.http.post("/v1/chat/completions", json={**payload, **options}, headers=self.headers)


class MonitorTests(MonitorFixture):
    async def test_openai_direct_terminal_with_optional_usage_and_no_eof(self):
        for has_usage in (True, False):
            closed = asyncio.Event()
            async def stream():
                try:
                    yield openai_handler.FakeChatCompletionChunk({
                        "id": "test", "object": "chat.completion.chunk", "created": 1, "model": "test",
                        "choices": [{"index": 0, "delta": {"content": "ready"}, "finish_reason": "length"}]})
                    if has_usage:
                        yield openai_handler.FakeChatCompletionChunk({"choices": [], "usage": {"total_tokens": 19}})
                    await asyncio.Event().wait()
                finally:
                    closed.set()
            with patch.object(openai_handler, "discover_project_id", new=AsyncMock(return_value="test")), \
                    patch.object(openai_handler.ExpressClientWrapper, "create", return_value=stream()) as create:
                response = await asyncio.wait_for(self.chat("gemini-4-carbon-openai"), 2)
            self.assertTrue(closed.is_set())
            create.assert_awaited_once()
            self.assertEqual(response.text.count("[DONE]"), 1)
            self.assertEqual(response.text.count("ready"), 1)
            self.assertEqual(response.text.count('"finish_reason": "length"'), 1)
            self.assertEqual(self.history.rows[-1]["status"], "length")
            if has_usage:
                self.assertEqual(self.history.rows[-1]["tokens"], 19)

    async def test_terminal_candidate_does_not_wait_for_transport_close(self):
        for count in (13, None):
            closed = asyncio.Event()
            async def stream(**_):
                async def chunks():
                    try:
                        yield types.GenerateContentResponse.model_validate(event({"text": "ready"}, "STOP", count))
                        await asyncio.Event().wait()
                    finally:
                        closed.set()
                return chunks()
            client = client_for(event({"text": "ready"}))
            client.aio.models.generate_content_stream = stream
            self.build.return_value = client
            response = await asyncio.wait_for(self.chat(), 2)
            self.assertTrue(closed.is_set())
            self.assertEqual(response.text.count("[DONE]"), 1)
            self.assertEqual(response.text.count("ready"), 1)
            self.assertEqual(self.history.rows[-1]["status"], "ok")
        self.assertEqual(self.build.await_count, 2)

    async def test_dashboard_is_served_without_exposing_stats(self):
        page = await self.http.get("/dashboard")
        self.assertEqual(page.status_code, 200)
        self.assertIn("text/html", page.headers["content-type"])
        self.assertIn("查看请求统计", page.text)
        self.assertNotIn("test-secret", page.text)
        self.assertEqual((await self.http.get("/v1/stats")).status_code, 401)
        self.assertEqual((await self.http.get("/v1/stats", headers=self.headers)).status_code, 200)

    async def test_retry_counted_once_and_no_secrets(self):
        client = client_for(event({"text": "private-output"}, "STOP", 24))
        self.build.side_effect = [limited(), client]
        with patch.object(chat_api, "backoff", return_value=0.03):
            response = await self.chat()
        self.assertEqual(response.status_code, 200)
        self.assertEqual((await self.http.get("/v1/stats")).status_code, 401)
        result = await self.http.get("/v1/stats", headers=self.headers)
        self.assertNotIn("private", result.text)
        self.assertNotIn("test-secret", result.text)
        row, = result.json()["recent"]
        self.assertEqual((row["status"], row["limits"], row["attempts"], row["tokens"]), ("ok", 1, 2, 24))
        self.assertGreaterEqual(row["wait"], 20)
        self.assertGreaterEqual(row["first"], row["wait"])
        self.assertGreaterEqual(row["elapsed"], row["first"])
        client.aio.aclose.assert_awaited_once()
        client.close.assert_called_once()

    async def test_live_retry_and_incremental_stats(self):
        waiting = asyncio.Event()
        resume = asyncio.Event()
        async def hold(request, seconds):
            waiting.set()
            await resume.wait()
            chat_api.cooldowns.until.clear()
            return False

        self.build.side_effect = [limited("12"), client_for(event({"text": "ok"}, "STOP"))]
        before = (await self.http.get("/v1/stats", headers=self.headers)).json()
        url = "/v1/stats?since=" + before["revision"]
        with patch.object(chat_api, "_sleep_unless_disconnected", hold), patch.object(config, "RETRY_429_ROUNDS", 100):
            task = asyncio.create_task(self.chat())
            await asyncio.wait_for(waiting.wait(), 3)
            try:
                snap = (await self.http.get(url, headers=self.headers)).json()
                self.assertNotIn("recent", snap)
                active, = snap["active"]
                self.assertEqual((active["round"], active["round_limit"], active["next_round"]), (1, 100, 2))
                self.assertEqual((active["status"], active["wait_code"]), ("waiting", 429))
                self.assertTrue(0 < active["retry_in_ms"] <= active["delay_ms"] <= 12000)
                await asyncio.sleep(0.02)
                second = (await self.http.get(url, headers=self.headers)).json()["active"][0]
                self.assertLess(second["retry_in_ms"], active["retry_in_ms"])
            finally:
                resume.set()
                await task
        result = (await self.http.get(url, headers=self.headers)).json()
        self.assertFalse(result["active"])
        self.assertEqual(result["recent"][0]["status"], "ok")
        self.assertNotIn("retry_in_ms", result["recent"][0])

    async def test_multiple_keys_one_round(self):
        async def build(key, *_):
            if key == "a":
                raise limited()
            row = metrics.current.get().snapshot()
            self.assertEqual((row["round"], row["attempts"], row["retry_in_ms"]), (1, 2, None))
            return client_for(event({"text": "ok"}, "STOP"))
        self.build.side_effect = build
        with patch.object(app.state.express_key_manager, "express_keys", ["a", "b"]):
            self.assertEqual((await self.chat()).status_code, 200)
        self.assertEqual(self.history.rows[-1]["attempts"], 2)

    async def test_rate_limit_after_output_keeps_partial_text_without_replay(self):
        exc = errors.ClientError(429, {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED"}},
                                 response=httpx.Response(200))
        self.build.return_value = client_for(event({"text": "partial"}), exc)
        response = await self.chat()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.text.count("partial"), 1)
        self.assertIn('"code": 429', response.text)
        self.assertEqual(response.text.count("[DONE]"), 1)
        self.assertEqual(self.build.await_count, 1)
        row, = self.history.rows
        self.assertEqual((row["status"], row["limits"]), ("stream_429", 1))
        self.assertIsNotNone(row["first"])

    async def test_rate_limit_after_thought_is_before_output(self):
        self.build.return_value = client_for(event({"text": "thinking", "thought": True}), limited())
        await self.chat()
        row, = self.history.rows
        self.assertEqual((row["status"], row["first"], row["limits"]), ("429", None, 1))

    async def test_old_limit_does_not_turn_length_into_stream_limit(self):
        self.build.side_effect = [limited(), client_for(event({"text": "partial"}, "MAX_TOKENS"))]
        with patch.object(chat_api, "backoff", return_value=0.01):
            await self.chat()
        row, = self.history.rows
        self.assertEqual((row["status"], row["limits"]), ("length", 1))

    async def test_network_then_success_independent_of_rate_limit(self):
        first = client_for(event({"text": "uncommitted", "thought": True}), aiohttp.ServerDisconnectedError())
        self.build.side_effect = [first, limited(), client_for(event({"text": "recovered"}, "STOP"))]
        with patch.object(chat_api, "backoff", return_value=0.025), patch.object(config, "SSE_HEARTBEAT_SECONDS", 0.005), \
                patch.object(config, "RETRY_429_ROUNDS", 2), patch.object(config, "DISCONNECT_LIMIT", 2):
            response = await self.chat()
        row, = self.history.rows
        self.assertEqual((row["status"], row["attempts"], row["limits"], row["disconnects"]), ("ok", 3, 1, 1))
        self.assertGreaterEqual(row["first"], 40)
        self.assertIn(": keep-alive\n\n", response.text)
        self.assertNotIn("uncommitted", response.text)
        self.assertEqual(response.text.count("recovered"), 1)
        self.assertEqual(response.text.count("[DONE]"), 1)
        first.close.assert_called_once()

    async def test_network_retry_exhaustion(self):
        self.build.side_effect = aiohttp.ServerDisconnectedError()
        with patch.object(chat_api, "backoff", return_value=0.01), patch.object(config, "RETRY_429_ROUNDS", 100):
            response = await self.chat()
        self.assertEqual(response.status_code, 502)
        self.assertEqual(response.json()["error"]["type"], "upstream_disconnect")
        self.assertIn("更换节点", response.json()["error"]["message"])
        self.assertIn("3 次", response.json()["error"]["message"])
        row, = self.history.rows
        self.assertEqual((row["status"], row["first"], row["disconnects"]), ("disconnect", None, 3))
        self.assertEqual(self.build.await_count, 3)

    async def test_exhausted_after_heartbeat_is_one_sse_error(self):
        for index, (exc, code, status) in enumerate([
            (limited(), 429, "429"),
            (aiohttp.ServerDisconnectedError(), 502, "disconnect"),
        ]):
            self.build.side_effect = exc
            with patch.object(chat_api, "backoff", return_value=0.04), patch.object(config, "SSE_HEARTBEAT_SECONDS", 0.01):
                response = await self.chat(model=f"gemini-4-test-{index}")
            self.assertEqual(response.status_code, 200)
            self.assertIn(": keep-alive", response.text)
            self.assertEqual(response.text.count("[DONE]"), 1)
            events = [json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: {")]
            error, = [event["error"] for event in events if "error" in event]
            self.assertLessEqual(len(events), 2)
            for event in events[:-1]:
                self.assertEqual(event["choices"], [])
                self.assertIn("重连", event["message"])
            self.assertEqual(error["code"], code)
            row = self.history.rows[-1]
            self.assertEqual(row["status"], status)
            self.assertEqual(row["limits"] + row["disconnects"], 3)
            self.assertIsNone(row["first"])

    async def test_explicit_block_is_not_a_disconnect(self):
        self.build.return_value = client_for({"promptFeedback": {"blockReason": "PROHIBITED_CONTENT"}})
        await self.chat()
        self.assertEqual(self.build.await_count, 1)
        self.assertEqual(self.history.rows[-1]["status"], "blocked")

    async def test_fake_stream_disconnect_can_recover(self):
        first = client_for(event({"text":"unused"}))
        first.aio.models.generate_content.side_effect = aiohttp.ClientPayloadError("incomplete")
        self.build.side_effect = [first, client_for(event({"text":"ok"}, "STOP", 15))]
        with patch.object(config, "FAKE_STREAMING_ENABLED", True), patch.object(chat_api, "backoff", return_value=0.01):
            await self.chat()
        row, = self.history.rows
        self.assertEqual((row["status"], row["disconnects"], row["attempts"]), ("ok", 1, 2))

    async def test_network_after_output_ends_once_without_error_or_replay(self):
        error = aiohttp.ClientPayloadError(
            "Response payload is not completed: <TransferEncodingError: 400, message='Not enough data to satisfy transfer length header.'>")
        self.build.return_value = client_for(event({"text":"first "}), event({"text":"second"}), error)
        response = await self.chat()
        self.assertEqual(self.build.await_count, 1)
        self.assertNotIn('"error"', response.text)
        self.assertTrue(response.text.endswith("data: [DONE]\n\n"))
        chunks = [json.loads(s[6:]) for s in response.text.splitlines() if s.startswith("data: {")]
        self.assertEqual("".join(c["choices"][0]["delta"].get("content","") for c in chunks), "first second")
        self.assertEqual(chunks[-1]["choices"][0]["finish_reason"], "length")
        self.assertEqual(chunks[-1]["interrupted"], "upstream_disconnect")
        self.assertIn("更换节点", chunks[-1]["message"])
        row, = self.history.rows
        self.assertEqual((row["status"], row["limits"], row["disconnects"]), ("stream_disconnect", 0, 1))
        stats = (await self.http.get("/v1/stats", headers=self.headers)).json()
        self.assertIn("更换节点", stats["guide"][row["status"]][1])
        self.assertEqual(sum("message" in chunk for chunk in chunks), 1)
        self.assertNotIn("guide", (await self.http.get("/v1/stats?since=" + stats["revision"],
                                                       headers=self.headers)).json())

    async def test_multi_key_disconnect_budget_survives_429_and_key_change(self):
        drop = aiohttp.ServerDisconnectedError()
        self.build.side_effect = [drop, limited(), drop, client_for(event({"text": "unreachable"}, "STOP"))]
        with patch.object(app.state.express_key_manager, "express_keys", ["a", "b"]), \
                patch.object(config, "RETRY_429_ROUNDS", 100), patch.object(config, "DISCONNECT_LIMIT", 2), \
                patch.object(chat_api, "backoff", return_value=0.02):
            response = await self.chat()
        self.assertEqual([call.args[0] for call in self.build.await_args_list], ["a", "a", "b"])
        self.assertIn("2 次", response.json()["error"]["message"])
        row, = self.history.rows
        self.assertEqual((row["status"], row["limits"], row["disconnects"]), ("disconnect", 1, 2))
        self.assertNotIn(("gemini-4-carbon", 1), chat_api.cooldowns.until)

    async def test_disable_reconnect_does_not_disable_429_retries(self):
        self.build.side_effect = [limited(), limited(), aiohttp.ServerDisconnectedError()]
        with patch.object(config, "DISCONNECT_LIMIT", 1), patch.object(chat_api, "backoff", return_value=0.02):
            response = await self.chat(stream=False)
        self.assertEqual(response.status_code, 502)
        row, = self.history.rows
        self.assertEqual((row["attempts"], row["limits"], row["disconnects"]), (3, 2, 1))

    async def test_reconnect_alert_once_without_first_token_or_round_change(self):
        drop = aiohttp.ServerDisconnectedError()
        self.build.side_effect = [drop, drop, drop, client_for(event({"text": "ok"}, "STOP"))]
        snapshots = []
        async def hold(*_):
            snapshots.append(metrics.current.get().snapshot())
            await asyncio.sleep(0.05)
            return False
        with patch.object(config, "SSE_HEARTBEAT_SECONDS", 0.005), patch.object(config, "DISCONNECT_LIMIT", 4), \
                patch.object(config, "RETRY_429_ROUNDS", 1), patch.object(chat_api, "_sleep_unless_disconnected", hold):
            response = await self.chat()
        self.assertEqual([(r["round"], r["disconnects"], r["disconnect_limit"], r["first"]) for r in snapshots],
                         [(1, 1, 4, None), (1, 2, 4, None), (1, 3, 4, None)])
        chunks = [json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: {")]
        alert, = [c for c in chunks if "message" in c]
        self.assertEqual(alert["choices"], [])
        self.assertIn("更换代理节点", alert["message"])
        self.assertEqual(self.history.rows[-1]["status"], "ok")
        self.assertGreaterEqual(self.history.rows[-1]["first"], 130)

    async def test_alerts_can_be_disabled_without_hiding_errors(self):
        self.build.side_effect = [client_for(event({"text": "partial"}), aiohttp.ServerDisconnectedError()),
                                  ValueError("400 INVALID_ARGUMENT")]
        with patch.object(config, "TAVERN_STREAM_ALERTS", False):
            response = await self.chat()
            self.assertNotIn('"message"', response.text)
            self.assertIn("upstream_disconnect", response.text)
            self.assertIn("参数", (await self.chat()).json()["error"]["message"])

    async def test_429_wait_notice_only_once_across_many_rounds(self):
        self.build.side_effect = [limited() for _ in range(5)] + [client_for(event({"text": "ok"}, "STOP"))]
        with patch.object(config, "SSE_HEARTBEAT_SECONDS", 0.005), patch.object(chat_api, "backoff", return_value=0.055), \
                patch.object(config, "RETRY_429_ROUNDS", 100):
            response = await self.chat()
        chunks = [json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: {")]
        notice, = [c for c in chunks if "message" in c]
        self.assertIn("429", notice["message"])
        self.assertNotIn("节点", notice["message"])
        self.assertEqual(notice["choices"], [])
        row, = self.history.rows
        self.assertEqual((row["status"], row["attempts"], row["limits"], row["disconnects"]), ("ok", 6, 5, 0))

    async def test_reconnect_respects_new_cooldown_from_another_request(self):
        async def cool(*_):
            chat_api.cooldowns.pause("gemini-4-carbon", 0, 90, 429)
            return False
        self.build.side_effect = [aiohttp.ServerDisconnectedError(), client_for(event({"text": "ok"}, "STOP"))]
        with patch.object(app.state.express_key_manager, "express_keys", ["a", "b"]), \
                patch.object(chat_api, "_sleep_unless_disconnected", cool):
            await self.chat()
        self.assertEqual([call.args[0] for call in self.build.await_args_list], ["a", "b"])
        row, = self.history.rows
        self.assertEqual((row["status"], row["attempts"], row["disconnects"]), ("ok", 2, 1))

    async def test_direct_and_sa_reconnects_independent_of_express_rounds(self):
        with patch.object(config, "RETRY_429_ROUNDS", 100), patch.object(config, "DISCONNECT_LIMIT", 2), \
                patch.object(chat_api, "backoff", return_value=0.01), \
                patch.object(chat_api.OpenAIDirectHandler, "process_request", side_effect=httpx.ReadError("gone")) as direct, \
                patch.object(app.state.credential_manager, "get_credentials", return_value=(object(), "project")), \
                patch.object(chat_api.genai, "Client", side_effect=aiohttp.ServerDisconnectedError()) as sa:
            for model in ("gemini-4-carbon-openai", "[PAY]gemini-4-carbon"):
                result = await self.http.post("/v1/chat/completions", headers=self.headers,
                                              json={"model": model if model.startswith("[") else "[EXPRESS] " + model,
                                                    "messages": [], "stream": True})
                self.assertEqual(result.status_code, 502)
                self.assertEqual(self.history.rows[-1]["disconnects"], 2)
            self.assertEqual((direct.await_count, sa.call_count), (2, 2))

    async def test_explicit_http_errors_keep_codes_and_suggestions(self):
        for code in (400, 401, 403, 404, 407, 408, 413, 422, 429, 500, 502, 503, 504, 507):
            with self.subTest(code=code), patch.object(config, "RETRY_429_ROUNDS", 1):
                request = httpx.Request("POST", "https://test.invalid/?key=private-key")
                upstream = httpx.Response(code, request=request)
                self.build.side_effect = httpx.HTTPStatusError("private-message 429", request=request, response=upstream)
                response = await self.chat(model=f"gemini-4-{code}")
                self.assertEqual(response.status_code, code)
                error = response.json()["error"]
                self.assertEqual(error["code"], code)
                self.assertIn(str(code), error["message"])
                self.assertNotIn("更换节点", response.text)
                self.assertNotIn("private", response.text)
                row = self.history.rows[-1]
                self.assertEqual((row["status"], row["disconnects"], row["limits"]), (str(code), 0, int(code == 429)))

    async def test_diagnostic_after_heartbeat_preserves_upstream_status(self):
        async def delayed(*_):
            await asyncio.sleep(0.04)
            raise errors.ClientError(400, {"error": {"code": 400, "status": "INVALID_ARGUMENT",
                                                     "message": "private-message 429"}})
        self.build.side_effect = delayed
        with patch.object(config, "SSE_HEARTBEAT_SECONDS", 0.005):
            response = await self.chat()
        self.assertIn(": keep-alive", response.text)
        self.assertEqual(response.status_code, 200)
        error, = [json.loads(line[6:])["error"] for line in response.text.splitlines() if line.startswith("data: {")]
        self.assertEqual(error["code"], 400)
        self.assertIn("参数", error["message"])
        self.assertNotIn("private", response.text)
        row, = self.history.rows
        self.assertEqual((row["status"], row["attempts"], row["limits"]), ("400", 1, 0))

    async def test_classify_connection_failures_without_blind_retries(self):
        tls = httpx.ConnectError("connect failed")
        tls.__cause__ = ssl.SSLCertVerificationError("private-message")
        for exc, status, hint in (
            (httpx.ProxyError("407 Proxy Authentication Required"), "407", "认证"),
            (httpx.ProxyError("tunnel refused"), "proxy", "更换节点"),
            (httpx.ConnectError("refused"), "connect", "更换节点"),
            (socket.gaierror("unknown host"), "dns", "DNS"),
            (tls, "tls", "证书"),
            (ValueError("private-message 429 or 503"), "error", "Termux"),
        ):
            with self.subTest(status=status):
                self.build.side_effect = exc
                response = await self.chat(stream=False)
                self.assertIn(hint, response.json()["error"]["message"])
                self.assertNotIn("private", response.text)
                row = self.history.rows[-1]
                self.assertEqual((row["status"], row["attempts"], row["disconnects"]), (status, 1, 0))

    async def test_stream_error_code_after_output_and_tool_failure(self):
        self.build.return_value = client_for(event({"text": "partial"}), errors.ServerError(
            500, {"error": {"code": 500, "status": "INTERNAL"}}, response=httpx.Response(200)))
        response = await self.chat()
        self.assertEqual(response.text.count("partial"), 1)
        self.assertEqual(self.history.rows[-1]["status"], "500")
        for finish, status in (("MALFORMED_FUNCTION_CALL", "tool"), ("SAFETY", "blocked")):
            for stream, fake in ((True, False), (True, True), (False, False)):
                with self.subTest(finish=finish, stream=stream, fake=fake), patch.object(
                        config, "FAKE_STREAMING_ENABLED", fake):
                    self.build.return_value = client_for({"candidates": [{"finishReason": finish}]})
                    await self.chat(stream=stream)
                    row = self.history.rows[-1]
                    self.assertEqual((row["status"], row["attempts"], row["disconnects"]), (status, 1, 0))

    async def test_tavern_no_duplicate_header_and_closed_partial_json(self):
        name = "corridor_submit_story"
        start = event({"functionCall": {"name": name, "willContinue": True}})
        value = '未完"内容\n🌸'
        part = event({"functionCall": {"partialArgs": [
            {"jsonPath": "$.content", "stringValue": value, "willContinue": True}], "willContinue": True}})
        self.build.side_effect = [
            client_for(start, aiohttp.ClientPayloadError("incomplete")),
            client_for(start, part, aiohttp.ServerDisconnectedError()),
        ]
        with patch.object(chat_api, "backoff", return_value=0.01):
            response = await self.chat(tools=[{"type": "function", "function": {"name": name,
                "parameters": {"type": "object", "properties": {"content": {"type": "string"}}}}}],
                tool_choice={"type":"function", "function":{"name": name}})
        calls = [call for s in response.text.splitlines() if s.startswith("data: {")
                 for call in json.loads(s[6:])["choices"][0]["delta"].get("tool_calls", [])]
        self.assertEqual(sum("id" in call for call in calls), 1)
        self.assertEqual(json.loads("".join(c["function"]["arguments"] for c in calls)), {"content": value})
        self.assertEqual(self.build.await_count, 2)
        self.assertEqual(self.history.rows[-1]["disconnects"], 2)
        self.assertEqual(self.history.rows[-1]["status"], "stream_disconnect")

    async def test_clean_eof_is_not_success(self):
        self.build.side_effect = [client_for(event({"text":"thinking", "thought": True})),
                                  client_for(event({"text":"partial"}))]
        with patch.object(chat_api, "backoff", return_value=0.01):
            response = await self.chat()
        self.assertEqual(self.build.await_count, 2)
        self.assertIn("partial", response.text)
        self.assertNotIn("thinking", response.text)
        self.assertEqual(self.history.rows[-1]["status"], "stream_disconnect")

    async def test_nonstream_reconnect_and_bad_request(self):
        self.build.side_effect = [httpx.RemoteProtocolError("peer closed"), client_for(event({"text":"ok"}, "STOP")),
                                  ValueError("400 INVALID_ARGUMENT")]
        with patch.object(chat_api, "backoff", return_value=0.01):
            response = await self.chat(stream=False)
            self.assertEqual(response.json()["choices"][0]["message"]["content"], "ok")
            bad = await self.chat(stream=False)
            self.assertEqual(bad.status_code, 400)
        self.assertEqual(self.build.await_count, 3)
        self.assertEqual([r["disconnects"] for r in self.history.rows], [1, 0])

    async def test_heartbeat_before_first_and_midstream(self):
        client = client_for(event({"text":"sample"}))
        async def generate(**_):
            async def chunks():
                await asyncio.sleep(0.05)
                yield types.GenerateContentResponse.model_validate(event({"text":"first"}))
                await asyncio.sleep(0.05)
                yield types.GenerateContentResponse.model_validate(event({"text":"last"}, "STOP", 8))
            return chunks()
        client.aio.models.generate_content_stream = generate
        self.build.return_value = client
        with patch.object(config, "SSE_HEARTBEAT_SECONDS", 0.01):
            response = await self.chat()
        before, after = response.text.split('"first"')
        self.assertIn(": keep-alive\n\n", before)
        self.assertIn(": keep-alive\n\n", after)
        row, = self.history.rows
        self.assertGreaterEqual(row["first"], 40)
        self.assertEqual((row["tokens"], row["status"]), (8, "ok"))

    async def test_stop_during_wait_does_not_replay(self):
        self.build.side_effect = aiohttp.ServerDisconnectedError()
        stop = asyncio.Event()
        body = json.dumps({"model":"[EXPRESS] gemini-4-carbon","messages":[{"role":"user","content":"hi"}],
                           "stream":True}).encode()
        async def receive():
            nonlocal body
            if body:
                message, body = body, None
                return {"type":"http.request", "body":message, "more_body":False}
            await stop.wait()
            return {"type":"http.disconnect"}
        async def send(event):
            if event.get("body", b"").startswith(b":"):
                stop.set()
        scope = {"type":"http", "method":"POST", "path":"/v1/chat/completions","query_string":b"",
                 "headers":[(b"authorization", b"Bearer test-secret"),(b"content-type", b"application/json")]}
        with patch.object(config, "SSE_HEARTBEAT_SECONDS", 0.02):
            await asyncio.wait_for(app(scope, receive, send), 2)
        self.assertEqual(self.build.await_count, 1)
        self.assertEqual(self.history.rows[-1]["status"], "cancelled")
        self.assertFalse(self.history.active)

    async def test_retry_after_and_model_isolation(self):
        self.build.side_effect = [limited("90"), client_for(event({"text": "ok"}, "STOP", 18))]
        for _ in range(2):
            response = await self.chat()
            self.assertEqual(response.status_code, 429)
            self.assertGreater(int(response.headers["retry-after"]), 80)
        self.assertEqual(self.build.await_count, 1)
        self.assertEqual((await self.chat("gemini-4-neon", stream=False)).status_code, 200)
        self.assertEqual([r["status"] for r in self.history.rows], ["429", "429", "ok"])
        self.assertEqual(self.history.rows[-1]["tokens"], 18)

    async def test_skip_cooling_key(self):
        with patch.object(app.state.express_key_manager, "express_keys", ["a", "b"]):
            chat_api.cooldowns.pause("gemini-4-carbon", 0, 80)
            self.build.return_value = client_for(event({"text": "ok"}, "STOP"))
            await self.chat()
            self.assertEqual(self.build.await_args.args[0], "b")
            self.assertIsNone(self.history.rows[-1]["tokens"])

    async def test_overload_is_not_a_rate_limit(self):
        exc = ValueError("503 UNAVAILABLE")
        exc.response = SimpleNamespace(headers={"Retry-After": "60"})
        self.build.side_effect = exc
        self.assertEqual((await self.chat()).status_code, 503)
        self.assertEqual(self.history.rows[-1]["limits"], 0)
        self.assertEqual(self.build.await_count, 1)

    async def test_fake_streaming_and_empty_completion(self):
        with patch.object(config, "FAKE_STREAMING_ENABLED", True), patch.object(
                config, "FAKE_STREAMING_INTERVAL_SECONDS", 0.001):
            self.build.return_value = client_for(event({"text": "A"}, "STOP", 12))
            await self.chat()
            self.assertEqual(self.history.rows[-1]["tokens"], 12)
            self.assertEqual(self.history.rows[-1]["status"], "ok")
        self.build.return_value = client_for(event({"text": ""}, "STOP"))
        await self.chat()
        self.assertEqual(self.history.rows[-1]["status"], "empty")

    async def test_stream_error_and_heartbeat(self):
        self.build.return_value = client_for(event({"text": "thinking", "thought": True}), ValueError("failed"))
        response = await self.chat()
        self.assertIn('"error"', response.text)
        row, = self.history.rows
        self.assertEqual(row["status"], "error")
        self.assertIsNone(row["first"])
        r = metrics.Record()
        for delta in ({"content": ""}, {"reasoning_content": "not visible"},
                      {"tool_calls": [{"function": {"name": "corridor_submit_story", "arguments": '{"content":"'}}]}):
            r.observe(b"data: " + json.dumps({"choices": [{"delta": delta}]}).encode())
        self.assertIsNone(r.first)
        r.observe(b'data: {"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"hello"}}]}}]}')
        self.assertIsNotNone(r.first)
        self.assertEqual(r.outcome(200, False), "cancelled")

    async def test_tool_tokens_and_truncation(self):
        name = "corridor_submit_story"
        self.build.return_value = client_for(
            event({"functionCall": {"name": name, "willContinue": True}}, count=5),
            event({"functionCall": {"partialArgs": [{"jsonPath": "$.content", "stringValue": "hi"}]}}, "STOP", 17))
        await self.chat(tools=[{"type": "function", "function": {"name": name,
                         "parameters": {"type": "object", "properties": {"content": {"type": "string"}}}}}],
                        tool_choice={"type": "function", "function": {"name": name}})
        row, = self.history.rows
        self.assertEqual((row["status"], row["tokens"]), ("ok", 17))
        self.build.return_value = client_for(event({"text": "incomplete"}, "MAX_TOKENS", 33))
        await self.chat()
        self.assertEqual(self.history.rows[-1]["status"], "length")

    async def test_concurrent_requests(self):
        entered, release = asyncio.Event(), asyncio.Event()
        async def build(key, model, *_):
            if model.endswith("carbon"):
                entered.set()
                await release.wait()
                return client_for(event({"text": "a"}, "STOP", 5))
            return client_for(event({"text": "b"}, "STOP", 9))
        self.build.side_effect = build
        task = asyncio.create_task(self.chat())
        await asyncio.wait_for(entered.wait(), 2)
        await self.chat("gemini-4-neon")
        stats = (await self.http.get("/v1/stats", headers=self.headers)).json()
        self.assertEqual(len(stats["active"]), 1)
        self.assertEqual(stats["recent"][0]["tokens"], 9)
        release.set()
        await task
        self.assertEqual(self.history.rows[-1]["tokens"], 5)
        self.assertFalse(self.history.active)

    def test_disk_rotation(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.jsonl"
            store = metrics.History(path)
            for i in range(2 * metrics.LIMIT + 3):
                r = metrics.Record()
                r.model = str(i)
                store.finish(r, "ok")
            again = metrics.History(path)
            self.assertEqual(len(again.rows), metrics.LIMIT)
            self.assertEqual(again.rows, store.rows)
            self.assertLess(again.writes, metrics.LIMIT * 2)

    def test_server_delay(self):
        exc = limited()
        exc.details = {"error": {"details": [{"retryDelay": "2.5s"}]}}
        self.assertEqual(limits.retry_after(exc), 2.5)
        exc.details = {"message": json.dumps(exc.details)}
        self.assertEqual(limits.retry_after(exc), 2.5)
        self.assertEqual(limits.retry_after(limited("bad")), 0)
