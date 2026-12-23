import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from google.genai import types

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))
import api_helpers as api
from models import OpenAIRequest


def request_for(name="corridor_submit_story", model="gemini-4-carbon"):
    return OpenAIRequest(
        model="[EXPRESS] " + model, stream=True, messages=[],
        tools=[{"type": "function", "function": {
            "name": name, "parameters": {
                "type": "object", "properties": {"content": {"type": "string"}},
                "required": ["content"],
            },
        }}],
        tool_choice={"type": "function", "function": {"name": name}},
    )


def chunk(*calls, finish=None):
    parts = [types.Part(function_call=types.FunctionCall(**call)) for call in calls]
    return types.GenerateContentResponse(candidates=[
        types.Candidate(content=types.Content(parts=parts), finish_reason=finish)
    ])


async def stream(*items):
    for item in items:
        if isinstance(item, Exception):
            raise item
        yield item


def unpack(event):
    assert event.startswith("data: ") and event.endswith("\n\n")
    return json.loads(event[6:])


@patch.object(api.app_config, "FAKE_STREAMING_ENABLED", False)
class TavernStreamTests(unittest.IsolatedAsyncioTestCase):
    async def open(self, request, *streams):
        self.generate = AsyncMock(side_effect=streams)
        client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(
            generate_content_stream=self.generate
        )))
        response = await api.execute_gemini_call(
            client, request.model.split()[-1], lambda _: [],
            api.create_generation_config(request), request,
        )
        return response.body_iterator

    async def test_stream_before_finish(self):
        for name, model in (("corridor_submit_story", "gemini-4-carbon"),
                            ("output_everything_here", "gemini-4-neon")):
            values = ['你好"\\\n', '🌸\t再见']
            source = stream(
                chunk({"name": name, "willContinue": True}),
                *(chunk({"partialArgs": [{"jsonPath": "$.content", "stringValue": value,
                                          "willContinue": True}], "willContinue": True})
                  for value in values),
                chunk({"partialArgs": [{"jsonPath": "$.content"}], "willContinue": True}),
                chunk({}), chunk(finish="STOP"), types.GenerateContentResponse(),
            )
            response = await self.open(request_for(name, model), source)
            cfg = self.generate.call_args.kwargs["config"]["tool_config"]["function_calling_config"]
            self.assertEqual(cfg, {"mode": "ANY", "allowed_function_names": [name],
                                   "stream_function_call_arguments": True})
            events = [s async for s in response]
            self.assertEqual(events[-1], "data: [DONE]\n\n")
            choices = [unpack(s)["choices"][0] for s in events[:-1]]
            self.assertEqual([c["finish_reason"] for c in choices if c["finish_reason"]], ["tool_calls"])
            calls = [c["delta"]["tool_calls"][0] for c in choices[:-1]]
            self.assertEqual([c["function"].get("name") for c in calls if "id" in c], [name])
            args = [c["function"]["arguments"] for c in calls]
            self.assertIn("你好", args[1])
            self.assertEqual(json.loads("".join(args)), {"content": "".join(values)})

    async def test_snapshot_does_not_duplicate_prefix(self):
        response = await self.open(request_for(), stream(
            chunk({"name": "corridor_submit_story", "willContinue": True,
                   "partialArgs": [{"jsonPath": "$.content", "stringValue": "first"}]}),
            chunk({"args": {"content": "first second"}}, finish="STOP"),
        ))
        calls = [unpack(s)["choices"][0]["delta"]["tool_calls"][0] async for s in response if "[DONE]" not in s]
        self.assertEqual(json.loads("".join(c["function"]["arguments"] for c in calls))["content"], "first second")

    async def test_rejected_option_falls_back_once(self):
        response = await self.open(request_for(), stream(ValueError("400 unsupported streamFunctionCallArguments")),
                                   stream(chunk({"name": "corridor_submit_story", "args": {"content": "ok"}}, finish="STOP")))
        events = [s async for s in response]
        self.assertIn("ok", events[0])
        self.assertEqual(self.generate.await_count, 2)
        self.assertNotIn("stream_function_call_arguments", str(self.generate.call_args.kwargs))
        with self.assertRaisesRegex(ValueError, "429"):
            await self.open(request_for(), stream(ValueError("429 RESOURCE_EXHAUSTED")))
        self.assertEqual(self.generate.await_count, 1)

    async def test_error_and_disconnect_are_not_silent(self):
        for source, reason in (
            (stream(chunk(finish="MALFORMED_FUNCTION_CALL")), "MALFORMED_FUNCTION_CALL"),
            (stream(chunk({"name": "corridor_submit_story", "willContinue": True})), "finish_reason"),
            (stream(), "empty stream"),
        ):
            events = [s async for s in await self.open(request_for(), source)]
            self.assertIn(reason, unpack(events[-2])["error"]["message"])
            self.assertEqual(events[-1], "data: [DONE]\n\n")

    async def test_other_tools_and_models(self):
        for req in (request_for("other"), request_for(model="gemini-2.5-pro")):
            name = req.tools[0]["function"]["name"]
            response = await self.open(req, stream(chunk({"name": name, "args": {"content": "ok"}}, finish="STOP")))
            events = [s async for s in response]
            self.assertIn("ok", events[0])
            self.assertNotIn("stream_function_call_arguments", str(self.generate.call_args.kwargs))
        req = request_for()
        req.tool_choice = "required"
        self.assertEqual(api.create_generation_config(req)["tool_config"]["function_calling_config"], {"mode": "ANY"})
