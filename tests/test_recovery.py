import asyncio
import json
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from test_monitor import MonitorFixture, app, client_for, config, event, recovery, types, aiohttp, limited
from models import OpenAIRequest


class RecoveryTests(MonitorFixture):
    async def test_live_text_envelopes_only_return_decoded_content(self):
        origin = {"Origin": "http://localhost:8000"}
        for name in ("output_everything_here", "corridor_submit_story"):
            keys = (await self.http.post("/v1/replies/prepare", headers=origin)).json()
            self.headers["X-Vertex-Run"] = keys["vertex_run"]
            first = event({"functionCall": {"name": name, "willContinue": True}})
            part = event({"functionCall": {"partialArgs": [
                {"jsonPath": "$.content", "stringValue": '正文"\n', "willContinue": True}], "willContinue": True}})
            last = event({"functionCall": {"partialArgs": [
                {"jsonPath": "$.content", "stringValue": "末尾🌟"}]}}, "STOP", 20)
            self.build.return_value = client_for(first, part, last)
            await self.chat(tools=[{"type": "function", "function": {"name": name,
                        "parameters": {"type": "object", "properties": {"content": {"type": "string"}}}}}],
                        tool_choice={"type": "function", "function": {"name": name}})
            headers = {**origin, "X-Vertex-Read": keys["vertex_read"]}
            status = await self.http.post("/v1/replies/status", headers=headers)
            self.assertEqual(status.json(), {"status": "ok", "clipped": False, "can_resume": True, "text_tool": True})
            result = (await self.http.post("/v1/replies/recover", headers=headers)).json()
            self.assertTrue(result["can_resume"] and result["text_tool"])
            self.assertEqual(result["text"], '正文"\n末尾🌟')
            self.assertNotIn(name, str(result))
        self.assertEqual(self.build.await_count, 2)

    def test_unsafe_or_ambiguous_tools_never_become_live_text(self):
        name = "output_everything_here"
        tool = {"type": "function", "function": {"name": name, "parameters": {
            "type": "object", "properties": {"content": {"type": "string"}}}}}
        payload = OpenAIRequest(model="test", messages=[], tools=[tool], tool_choice="required")
        self.assertEqual(payload.text_output_tool(), name)
        def call(target=name, index=0, **extra):
            return {"tool_calls": [{"index": index, "type": "function", "function": {
                "name": target, "arguments": json.dumps(dict(content="text", **extra))}}]}
        for sequence in ([call("other")], [call(), call()], [call(), call("other", 1)],
                         [call(extra=1)], [{"content": "before"}, call()], [call(), {"content": "after"}],
                         [{"images": ["image"]}, call()]):
            item = recovery.Capture(SimpleNamespace(model="test", time=0), "token", ("host", "key"), payload)
            for delta in sequence:
                item.observe(delta)
            item.finalize()
            self.assertFalse(item.text_only)
        payload.tools[0]["function"]["parameters"]["properties"]["other"] = {"type": "string"}
        self.assertIsNone(payload.text_output_tool())

    async def prepare(self):
        r = await self.http.post("/v1/replies/prepare")
        self.assertEqual(r.status_code, 200)
        return r.json()["vertex_run"]

    async def stats(self):
        return (await self.http.get("/v1/stats", headers=self.headers)).json()

    async def start_stream(self, token, *, send_error=False, before_first=False):
        paused, resume, disconnect = asyncio.Event(), asyncio.Event(), asyncio.Event()
        client = client_for(event({"text": "one"}))

        async def generate(**_):
            async def chunks():
                if not before_first:
                    yield types.GenerateContentResponse.model_validate(event({"text": "one"}))
                paused.set()
                await resume.wait()
                yield types.GenerateContentResponse.model_validate(event({"text": "two"}, "STOP", 11))
            return chunks()

        client.aio.models.generate_content_stream = generate
        self.build.return_value = client
        body = json.dumps({"model": "[EXPRESS] gemini-4-carbon", "stream": True,
                           "messages": [{"role": "user", "content": "secret prompt"}]}).encode()
        sent = []

        async def receive():
            nonlocal body
            if body:
                packet, body = body, None
                return {"type": "http.request", "body": packet}
            await disconnect.wait()
            return {"type": "http.disconnect"}

        async def send(packet):
            if send_error and b"one" in packet.get("body", b""):
                raise BrokenPipeError()
            sent.append(packet.get("body", b""))

        headers = [(b"authorization", b"Bearer test-secret"), (b"content-type", b"application/json")]
        if token:
            headers.append((b"x-vertex-run", token.encode()))
        scope = {"type": "http", "method": "POST", "path": "/v1/chat/completions", "query_string": b"",
                 "client": ("127.0.0.1", 8020), "headers": headers}
        task = asyncio.create_task(app(scope, receive, send))
        self.addCleanup(resume.set)
        self.addCleanup(task.cancel)
        await asyncio.wait_for(paused.wait(), 2)
        if not send_error:
            disconnect.set()
        await asyncio.sleep(0.025)
        return task, resume, sent, client

    async def test_browser_ticket_scoped_to_origin_and_one_reply(self):
        origin = {"Origin": "http://127.0.0.1:8000"}
        keys = (await self.http.post("/v1/replies/prepare", headers=origin)).json()
        token, ticket = keys["vertex_run"], keys["vertex_read"]
        self.assertNotEqual(token, ticket)
        task, resume, _, _ = await self.start_stream(token)
        path = "/v1/replies/recover"
        headers = {**origin, "X-Vertex-Read": ticket}
        status_path = "/v1/replies/status"
        self.assertEqual((await self.http.post(status_path, headers=headers)).status_code, 202)
        self.assertEqual((await self.http.post(path, headers=headers)).status_code, 202)
        resume.set()
        await asyncio.wait_for(task, 2)
        response = await self.http.post(path, headers=headers)
        self.assertEqual(response.json()["text"], "onetwo")
        status = await self.http.post(status_path, headers=headers)
        self.assertEqual(status.json(), {"status": "ok", "clipped": False, "can_resume": True})
        self.assertEqual(status.headers["cache-control"], "no-store")
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertNotIn(ticket, json.dumps(await self.stats()))
        for override, status in [({"X-Vertex-Read": token}, 404),
                                 ({"Origin": "http://127.0.0.1:8001"}, 404),
                                 ({"Origin": "https://example.org"}, 403)]:
            self.assertEqual((await self.http.post(path, headers={**headers, **override})).status_code, status)
            self.assertEqual((await self.http.post(status_path, headers={**headers, **override})).status_code, status)
        await self.http.post("/v1/replies/stop", headers={"X-Vertex-Run": token})
        self.assertEqual((await self.http.post(path, headers=headers)).json()["text"], "onetwo")
        info = (await self.stats())["replies"][0]
        await self.http.delete("/v1/replies/" + info["id"], headers=self.headers)
        self.assertEqual((await self.http.post(path, headers=headers)).status_code, 404)

    async def test_detach_before_or_after_first_and_failed_send(self):
        for before, failed in [(False, False), (True, False), (False, True)]:
            token = await self.prepare()
            task, resume, sent, client = await self.start_stream(token, send_error=failed, before_first=before)
            stats = await self.stats()
            active, = stats["active"]
            self.assertTrue(active["detached"] and active["linked"])
            self.assertNotIn(token, json.dumps(stats))
            resume.set()
            await asyncio.wait_for(task, 2)
            client.close.assert_called_once()
            self.assertNotIn(b"two", b"".join(sent))
            info = (await self.stats())["replies"][0]
            self.assertTrue(info["detached"])
            self.assertEqual(info["status"], "ok")
            reply = await self.http.get("/v1/replies/" + info["id"], headers=self.headers)
            self.assertEqual(reply.text, "two" if before else "onetwo")
            self.assertEqual(self.history.rows[-1]["tokens"], 11)
        self.assertEqual(self.build.await_count, 3)

    async def test_stop_after_disconnect_cancels_only_matching_request(self):
        token = await self.prepare()
        task, _, _, client = await self.start_stream(token)
        self.assertEqual((await self.http.post("/v1/replies/stop", headers={"X-Vertex-Run": "0"*64})).status_code, 404)
        self.assertFalse(task.done())
        r = await self.http.post("/v1/replies/stop", headers={"X-Vertex-Run": token})
        self.assertEqual(r.status_code, 204)
        await asyncio.wait_for(task, 1)
        client.close.assert_called_once()
        self.assertFalse(recovery.store.active or recovery.store.saved)
        self.assertEqual(self.history.rows[-1]["status"], "cancelled")

    async def test_stop_during_429_wait_before_socket_closes(self):
        token = await self.prepare()
        self.headers["X-Vertex-Run"] = token
        self.build.side_effect = limited("10")
        task = asyncio.create_task(self.chat())
        self.addCleanup(task.cancel)
        for _ in range(50):
            if any(r["status"] == "waiting" for r in (await self.stats())["active"]):
                break
            await asyncio.sleep(.01)
        response = await self.http.post("/v1/replies/stop", headers=self.headers)
        self.assertEqual(response.status_code, 204)
        await asyncio.wait_for(task, 1)
        self.assertEqual(self.build.await_count, 1)
        self.assertEqual(self.history.rows[-1]["status"], "cancelled")
        self.assertFalse(recovery.store.active or recovery.store.saved)

    async def test_concurrent_detached_requests_have_separate_stop_controls(self):
        first = await self.prepare()
        one, _, _, _ = await self.start_stream(first)
        two, resume, _, _ = await self.start_stream(await self.prepare())
        await self.http.post("/v1/replies/stop", headers={"X-Vertex-Run": first})
        await asyncio.wait_for(one, 1)
        self.assertFalse(two.done())
        resume.set()
        await asyncio.wait_for(two, 1)
        self.assertEqual([r["status"] for r in self.history.rows], ["cancelled", "ok"])
        self.assertEqual(len(recovery.store.saved), 1)

    async def test_stop_before_request_and_after_completion(self):
        for early in (True, False):
            token = await self.prepare()
            self.headers["X-Vertex-Run"] = token
            self.build.return_value = client_for(event({"text": "cached"}, "STOP"))
            if early:
                await self.http.post("/v1/replies/stop", headers=self.headers)
                self.assertEqual((await self.chat()).status_code, 499)
                self.build.assert_not_called()
                self.assertFalse(recovery.store.saved)
            else:
                await self.chat()
                item, = recovery.store.saved.values()
                expires = item.expires
                for _ in range(2):
                    response = await self.http.post("/v1/replies/stop", headers=self.headers)
                    self.assertEqual(response.json(), {"status": "completed"})
                    self.assertEqual(recovery.store.saved[item.id].data, b"cached")
                    self.assertEqual(item.expires, expires)

    async def test_stop_after_done_while_sdk_cleanup_is_still_blocked(self):
        closing, release = asyncio.Event(), asyncio.Event()
        async def stream(**_):
            async def chunks():
                try:
                    yield types.GenerateContentResponse.model_validate(event({"text": "ready"}, "STOP", 8))
                finally:
                    closing.set()
                    await release.wait()
            return chunks()
        client = client_for(event({"text": "ready"}))
        client.aio.models.generate_content_stream = stream
        self.build.return_value = client
        self.headers["X-Vertex-Run"] = await self.prepare()
        task = asyncio.create_task(self.chat())
        self.addCleanup(task.cancel)
        self.addCleanup(release.set)
        await asyncio.wait_for(closing.wait(), 2)
        response = await self.http.post("/v1/replies/stop", headers=self.headers)
        self.assertEqual(response.json(), {"status": "completed"})
        item, = recovery.store.saved.values()
        self.assertEqual(item.data, b"ready")
        release.set()
        self.assertEqual((await asyncio.wait_for(task, 2)).text.count("[DONE]"), 1)
        self.assertEqual(list(recovery.store.saved.values()), [item])
        self.assertEqual(self.history.rows[-1]["status"], "ok")

    async def test_clipped_and_interrupted_streams_are_not_live_resume_candidates(self):
        origin = {"Origin": "http://localhost:8000"}
        for interrupted in (False, True):
            keys = (await self.http.post("/v1/replies/prepare", headers=origin)).json()
            self.headers["X-Vertex-Run"] = keys["vertex_run"]
            self.build.return_value = (client_for(event({"text": "part"}), aiohttp.ServerDisconnectedError())
                                       if interrupted else client_for(event({"text": "too long"}, "STOP")))
            with patch.object(recovery, "MAX_BYTES", 5):
                await self.chat()
            for path in ("status", "recover"):
                response = await self.http.post("/v1/replies/" + path,
                    headers={**origin, "X-Vertex-Read": keys["vertex_read"]})
                self.assertFalse(response.json()["can_resume"])
                self.assertEqual(response.json()["clipped"], not interrupted)

    async def test_fallback_cancel_on_unmarked_disconnect(self):
        for token in (None, "1"*64):
            task, _, _, client = await self.start_stream(token)
            await asyncio.wait_for(task, 1)
            client.close.assert_called_once()
            self.assertFalse(recovery.store.saved)
            self.assertEqual(self.history.rows[-1]["status"], "cancelled")

    async def test_background_cancel_from_dashboard_and_deadline(self):
        for timeout in (False, True):
            with patch.object(recovery, "TTL", 0.1 if timeout else 600):
                task, _, _, _ = await self.start_stream(await self.prepare(), before_first=True)
                if not timeout:
                    active, = (await self.stats())["active"]
                    route = "/v1/replies/" + active["background_id"]
                    self.assertEqual((await self.http.delete(route)).status_code, 401)
                    await self.http.delete(route, headers=self.headers)
                await asyncio.wait_for(task, 1)
                self.assertFalse(recovery.store.active or recovery.store.saved)

    async def test_plain_text_only_and_no_disk_or_stats_leak(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "stats.jsonl"
            self.history.path = path
            self.build.return_value = client_for(event({"text": "secret-thought", "thought": True}),
                                                 event({"text": "<script>中文"}, "STOP"))
            await self.chat()
            stats = await self.stats()
            row, = stats["replies"]
            for secret in ("中文", "secret-thought", "private-message", "private-key", "test-secret", row["id"]):
                self.assertNotIn(secret, str(json.loads(path.read_text(encoding="utf8"))))
                if secret != row["id"]:
                    self.assertNotIn(secret, str(stats))
            route = "/v1/replies/" + row["id"]
            self.assertEqual((await self.http.get(route)).status_code, 401)
            self.assertEqual((await self.http.get(route, headers={**self.headers, "origin": "https://example.org"})).status_code, 403)
            result = await self.http.get(route, headers=self.headers)
            self.assertEqual(result.text, "<script>中文")
            self.assertEqual(result.headers["cache-control"], "no-store")
            self.assertTrue(result.headers["content-type"].startswith("text/plain"))
            await self.http.delete(route, headers=self.headers)
            self.assertEqual((await self.http.get(route, headers=self.headers)).status_code, 404)

    async def test_content_tool_extracts_partial_without_json_or_alert(self):
        name = "corridor_submit_story"
        value = '只保留"正文"。\n🌸'
        first = event({"functionCall": {"name": name, "willContinue": True}})
        part = event({"functionCall": {"partialArgs": [
            {"jsonPath": "$.content", "stringValue": value, "willContinue": True}], "willContinue": True}})
        self.build.return_value = client_for(first, part, aiohttp.ClientPayloadError("lost"))
        await self.chat(tools=[{"type": "function", "function": {"name": name,
                        "parameters": {"type": "object", "properties": {"content": {"type": "string"}}}}}],
                        tool_choice={"type": "function", "function": {"name": name}})
        item, = recovery.store.saved.values()
        self.assertEqual(item.data.decode(), value)
        self.assertEqual(item.status, "stream_disconnect")
        self.assertFalse(item.clipped)

    async def test_eviction_size_expiry_and_disabled(self):
        for i in range(4):
            self.build.return_value = client_for(event({"text": f"test{i}"}, "STOP"))
            await self.chat(stream=False)
        self.assertEqual([r.data for r in recovery.store.saved.values()], [b"test1", b"test2", b"test3"])
        with patch.object(recovery, "MAX_BYTES", 7), patch.object(recovery, "TTL", .05):
            self.build.return_value = client_for(event({"text": "你好世界"}, "STOP"))
            await self.chat()
            row = (await self.stats())["replies"][0]
            self.assertTrue(row["clipped"])
            self.assertEqual(recovery.store.saved[row["id"]].data.decode(), "你好")
            await asyncio.sleep(.08)
            self.assertNotIn(row["id"], recovery.store.saved)
        with patch.object(config, "REPLY_CACHE", False):
            self.assertEqual((await self.http.post("/v1/replies/prepare")).status_code, 403)
            self.assertNotIn("replies", await self.stats())
            await self.chat()
            self.assertEqual(len(recovery.store.saved), 2)
