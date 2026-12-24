import asyncio
import json
import sys
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import httpx
from google.genai import errors, types

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))
import auth
import config
import limits
import metrics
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


class MonitorTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.history = metrics.History()
        for module, attr, value in (
            (auth, "API_KEY", "test-secret"), (auth, "HUGGINGFACE", False),
            (metrics, "history", self.history), (config, "ROUNDROBIN", True),
            (config, "FAKE_STREAMING_ENABLED", False), (config, "RETRY_429_ROUNDS", 3),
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
