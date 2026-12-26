import asyncio
import math
import random
import time
import anyio
from typing import Any, Dict, List, Optional, Tuple
from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from starlette.background import BackgroundTask

# Google specific imports
from google.genai import types
from google import genai

# Local module imports
from models import OpenAIRequest
from auth import get_api_key
from message_processing import (
    create_gemini_prompt,
    create_encrypted_gemini_prompt,
    create_encrypted_full_gemini_prompt,
    ENCRYPTION_INSTRUCTIONS,
)
from api_helpers import (
    create_generation_config,
    execute_gemini_call,
)
from openai_handler import OpenAIDirectHandler
from project_id_discovery import discover_project_id
import config as app_config
import metrics
import recovery
import relay
from limits import backoff, cooldowns, retry_after
from diagnostics import create_openai_error_response, failure, failure_response, http_code

router = APIRouter()

_THINKING_SUFFIX_TO_LEVEL = {
    "-minimal": "MINIMAL",
    "-low": "LOW",
    "-medium": "MEDIUM",
    "-high": "HIGH",
}

_REASONING_EFFORT_TO_LEVEL = {
    "none": "MINIMAL",
    "minimal": "MINIMAL",
    "low": "LOW",
    "medium": "MEDIUM",
    "high": "HIGH",
}


def _is_transient_express_error(exc: Exception) -> bool:
    return http_code(exc) in (429, 503, 504)


def _is_retryable_express_error(exc: Exception) -> bool:
    return http_code(exc) in (401, 403, 429, 503, 504)


async def _sleep_unless_disconnected(fastapi_request: Request, seconds: float) -> bool:
    """Sleep in short slices and return True if the client disconnected early."""
    if getattr(fastapi_request.state, "live", False):
        # LiveResponse owns receive() and cancels us on http.disconnect.
        await asyncio.sleep(seconds)
        return False
    deadline = time.monotonic() + seconds
    while True:
        if await fastapi_request.is_disconnected():
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        await asyncio.sleep(min(0.5, remaining))


async def _close_client(client):
    with anyio.CancelScope(shield=True):
        try:
            await client.aio.aclose()
            client.close()
        except Exception:
            print("WARNING: Could not close Gemini client.")


def _limited_response(seconds, code=429):
    seconds = max(1, math.ceil(seconds))
    status = str(code)
    return JSONResponse(status_code=code, headers={"Retry-After": str(seconds)},
                        content=failure(status, delay=seconds))


def _get_ordered_express_keys(express_key_manager: Any) -> List[Tuple[int, str]]:
    """Build a non-repeating key order for this request, advancing round-robin if enabled."""
    all_keys = express_key_manager.get_all_keys_indexed()
    total = len(all_keys)
    if total == 0:
        return []
    if app_config.ROUNDROBIN:
        first = express_key_manager.get_express_api_key()
        start_idx = first[0] if first else 0
        return [all_keys[(start_idx + offset) % total] for offset in range(total)]
    shuffled = list(all_keys)
    random.shuffle(shuffled)
    return shuffled


async def _build_express_client(key_val: str, base_model_name: str, request_model: str, attempt: int, total_keys: int, original_idx: int) -> genai.Client:
    """Create a Vertex Express genai.Client for the given key and model."""
    if "gemini-2.5-pro" in base_model_name or "gemini-2.5-flash" in base_model_name:
        project_id = await discover_project_id(key_val)
        base_url = f"https://aiplatform.googleapis.com/v1/projects/{project_id}/locations/global"
        client = genai.Client(
            vertexai=True,
            api_key=key_val,
            http_options=types.HttpOptions(base_url=base_url),
        )
        client._api_client._http_options.api_version = None
        print(f"INFO: Attempt {attempt + 1}/{total_keys} - Using Vertex Express Mode custom URL for {request_model} (key index: {original_idx}).")
        return client
    client = genai.Client(vertexai=True, api_key=key_val)
    print(f"INFO: Attempt {attempt + 1}/{total_keys} - Using Vertex Express Mode SDK for {request_model} (key index: {original_idx}).")
    return client


def _configure_thinking(
    gen_config_dict: Dict[str, Any],
    base_model_name: str,
    thinking_level_suffix: Optional[str],
    is_nothinking_model: bool,
    is_max_thinking_model: bool,
    reasoning_effort: Optional[str],
) -> None:
    """Apply model-appropriate thinking_level (Gemini 4) or thinking_budget (2.5/3)."""
    if not isinstance(gen_config_dict.get("thinking_config"), dict):
        gen_config_dict["thinking_config"] = {}

    if "gemini-4" in base_model_name:
        level = thinking_level_suffix
        if level is None and is_nothinking_model:
            level = "MINIMAL"
        elif level is None and is_max_thinking_model:
            level = "HIGH"
        elif level is None and isinstance(reasoning_effort, str):
            level = _REASONING_EFFORT_TO_LEVEL.get(reasoning_effort.strip().lower())

        if level:
            gen_config_dict["thinking_config"]["thinking_level"] = level
            gen_config_dict["thinking_config"]["include_thoughts"] = level != "MINIMAL"
        else:
            gen_config_dict["thinking_config"]["include_thoughts"] = True
        return

    if "gemini-2.5-flash-lite" in base_model_name and is_max_thinking_model:
        gen_config_dict["thinking_config"]["include_thoughts"] = True
    elif "gemini-2.5-flash-lite" in base_model_name or "image" in base_model_name:
        gen_config_dict["thinking_config"]["include_thoughts"] = False
    else:
        gen_config_dict["thinking_config"]["include_thoughts"] = True

    if is_nothinking_model or is_max_thinking_model:
        if is_nothinking_model:
            budget = 128 if ("gemini-2.5-pro" in base_model_name or "gemini-3-pro" in base_model_name) else 0
        else:
            budget = 32768 if ("gemini-2.5-pro" in base_model_name or "gemini-3-pro" in base_model_name) else 24576
        gen_config_dict["thinking_config"]["thinking_budget"] = budget
        if budget == 0:
            gen_config_dict["thinking_config"]["include_thoughts"] = False


async def _invoke_gemini_request(
    client_to_use: Any,
    base_model_name: str,
    gen_config_dict: Dict[str, Any],
    request: OpenAIRequest,
    is_auto_model: bool,
    is_grounded_search: bool,
    is_encrypted_model: bool,
    is_encrypted_full_model: bool,
):
    """Execute a Gemini call (auto fallback modes or direct mode) with a ready client."""
    if is_auto_model:
        print(f"Processing auto model: {request.model}")
        attempts = [
            {"name": "base", "model": base_model_name, "prompt_func": create_gemini_prompt, "config_modifier": lambda c: c},
            {"name": "encrypt", "model": base_model_name, "prompt_func": create_encrypted_gemini_prompt, "config_modifier": lambda c: {**c, "system_instruction": ENCRYPTION_INSTRUCTIONS}},
            {"name": "old_format", "model": base_model_name, "prompt_func": create_encrypted_full_gemini_prompt, "config_modifier": lambda c: c},
        ]
        last_err = None
        for attempt in attempts:
            print(f"Auto-mode attempting: '{attempt['name']}' for model {attempt['model']}")
            current_gen_config_dict = attempt["config_modifier"](gen_config_dict.copy())
            try:
                return await execute_gemini_call(
                    client_to_use, attempt["model"], attempt["prompt_func"], current_gen_config_dict, request, is_auto_attempt=True
                )
            except Exception as e_auto:
                last_err = e_auto
                print(f"Auto-attempt '{attempt['name']}' for model {attempt['model']} failed: {e_auto}")
                if relay.disconnected(e_auto) or _is_retryable_express_error(e_auto):
                    raise
                await asyncio.sleep(1)

        raise last_err or RuntimeError("All auto-mode attempts failed.")

    current_prompt_func = create_gemini_prompt
    call_config = gen_config_dict.copy()
    if is_grounded_search:
        search_tool = types.Tool(google_search=types.GoogleSearch())
        tools = list(call_config.get("tools", [])) if isinstance(call_config.get("tools"), list) else []
        tools.append(search_tool)
        call_config["tools"] = tools
    elif is_encrypted_model:
        current_prompt_func = create_encrypted_gemini_prompt
    elif is_encrypted_full_model:
        current_prompt_func = create_encrypted_full_gemini_prompt

    return await execute_gemini_call(client_to_use, base_model_name, current_prompt_func, call_config, request)


async def _with_reconnects(fastapi_request, record, call, *, express_round=None, cooldown_key=None):
    """Retry only pre-output transport failures, with one budget across keys."""
    while True:
        # Another request can cool the key while this one waits to reconnect.
        if cooldown_key and cooldowns.remaining(*cooldown_key) > 0:
            return None
        record.attempts += 1
        record.round = express_round or record.attempts
        record.round_limit = app_config.RETRY_429_ROUNDS if express_round else record.disconnect_limit
        try:
            return await call()
        except Exception as exc:
            if not relay.disconnected(exc):
                raise
            record.disconnects += 1
            print(f"WARNING: Upstream disconnect {record.disconnects}/{record.disconnect_limit} ({type(exc).__name__})")

        if record.disconnects >= record.disconnect_limit:
            payload = failure("disconnect")
            payload["error"]["message"] = (
                f"首字前累计断连 {record.disconnects} 次，已停止重试。"
                "请检查网络，如使用代理，建议更换节点后重试。")
            return JSONResponse(status_code=502, content=payload)

        delay = backoff(record.disconnects - 1)
        record.begin_wait(express_round or record.disconnects + 1, delay, 502)
        try:
            if await _sleep_unless_disconnected(fastapi_request, delay):
                return JSONResponse(status_code=499, content=create_openai_error_response(
                    499, "Client disconnected during retry.", "client_closed_request"))
        finally:
            record.end_wait()


@router.post("/v1/chat/completions")
async def chat_completions(fastapi_request: Request, request: OpenAIRequest, api_key: str = Depends(get_api_key)):
    record = metrics.begin(request.model) or metrics.Record()
    record.disconnect_limit = app_config.DISCONNECT_LIMIT
    recovery.store.begin(fastapi_request, record, request.stream)
    fastapi_request.state.live = bool(request.stream)

    async def open_response():
        return await _dispatch(fastapi_request, request, record)

    if request.stream:
        return relay.LiveResponse(open_response)
    return await open_response()


async def _dispatch(fastapi_request, request, record):
    try:
        credential_manager_instance = fastapi_request.app.state.credential_manager
        express_key_manager_instance = fastapi_request.app.state.express_key_manager
        OPENAI_DIRECT_SUFFIX = "-openai"
        OPENAI_SEARCH_SUFFIX = "-openaisearch"
        EXPERIMENTAL_MARKER = "-exp-"
        PAY_PREFIX = "[PAY]"
        EXPRESS_PREFIX = "[EXPRESS] "

        is_openai_direct_model = False
        is_openai_search_model = False
        if request.model.endswith(OPENAI_DIRECT_SUFFIX) or request.model.endswith(OPENAI_SEARCH_SUFFIX):
            is_openai_search_model = request.model.endswith(OPENAI_SEARCH_SUFFIX)
            suffix_to_remove = OPENAI_SEARCH_SUFFIX if is_openai_search_model else OPENAI_DIRECT_SUFFIX
            temp_name_for_marker_check = request.model[:-len(suffix_to_remove)]
            if temp_name_for_marker_check.startswith(PAY_PREFIX) or \
               temp_name_for_marker_check.startswith(EXPRESS_PREFIX) or \
               EXPERIMENTAL_MARKER in temp_name_for_marker_check:
                is_openai_direct_model = True

        is_auto_model = request.model.endswith("-auto")
        is_grounded_search = request.model.endswith("-search")
        is_encrypted_model = request.model.endswith("-encrypt")
        is_encrypted_full_model = request.model.endswith("-encrypt-full")
        is_nothinking_model = request.model.endswith("-nothinking")
        is_max_thinking_model = request.model.endswith("-max")
        is_2k_image_model = request.model.endswith("-2k")
        is_4k_image_model = request.model.endswith("-4k")

        thinking_level_suffix = None
        matched_thinking_suffix = None
        for suffix, level in _THINKING_SUFFIX_TO_LEVEL.items():
            if request.model.endswith(suffix):
                thinking_level_suffix = level
                matched_thinking_suffix = suffix
                break

        base_model_name = request.model
        is_express_model_request = False
        if base_model_name.startswith(EXPRESS_PREFIX):
            is_express_model_request = True
            base_model_name = base_model_name[len(EXPRESS_PREFIX):]
        if base_model_name.startswith(PAY_PREFIX):
            base_model_name = base_model_name[len(PAY_PREFIX):]

        if is_openai_direct_model:
            suffix_to_remove = OPENAI_SEARCH_SUFFIX if is_openai_search_model else OPENAI_DIRECT_SUFFIX
            temp_base = request.model[:-len(suffix_to_remove)]
            if temp_base.startswith(EXPRESS_PREFIX):
                temp_base = temp_base[len(EXPRESS_PREFIX):]
            if temp_base.startswith(PAY_PREFIX):
                temp_base = temp_base[len(PAY_PREFIX):]
            base_model_name = temp_base
        elif is_auto_model:
            base_model_name = base_model_name[:-len("-auto")]
        elif is_grounded_search:
            base_model_name = base_model_name[:-len("-search")]
        elif is_encrypted_full_model:
            base_model_name = base_model_name[:-len("-encrypt-full")]
        elif is_encrypted_model:
            base_model_name = base_model_name[:-len("-encrypt")]
        elif is_nothinking_model:
            base_model_name = base_model_name[:-len("-nothinking")]
        elif is_max_thinking_model:
            base_model_name = base_model_name[:-len("-max")]
        elif matched_thinking_suffix:
            base_model_name = base_model_name[:-len(matched_thinking_suffix)]
        elif is_2k_image_model:
            base_model_name = base_model_name[:-len("-2k")]
        elif is_4k_image_model:
            base_model_name = base_model_name[:-len("-4k")]

        if is_openai_direct_model:
            async def call_direct():
                if is_express_model_request:
                    handler = OpenAIDirectHandler(express_key_manager=express_key_manager_instance)
                else:
                    handler = OpenAIDirectHandler(credential_manager=credential_manager_instance)
                return await relay.prime(await handler.process_request(
                    request, base_model_name, is_express=is_express_model_request, is_openai_search=is_openai_search_model))

            return await _with_reconnects(fastapi_request, record, call_direct)

        gen_config_dict = create_generation_config(request)
        _configure_thinking(
            gen_config_dict=gen_config_dict,
            base_model_name=base_model_name,
            thinking_level_suffix=thinking_level_suffix,
            is_nothinking_model=is_nothinking_model,
            is_max_thinking_model=is_max_thinking_model,
            reasoning_effort=getattr(request, "reasoning_effort", None),
        )

        async def call_gemini(client):
            try:
                response = await relay.prime(await _invoke_gemini_request(
                    client, base_model_name, gen_config_dict, request, is_auto_model,
                    is_grounded_search, is_encrypted_model, is_encrypted_full_model))
            except BaseException:
                await _close_client(client)
                raise
            response.background = BackgroundTask(_close_client, client)
            return response

        if is_express_model_request:
            ordered_keys = _get_ordered_express_keys(express_key_manager_instance)
            if not ordered_keys:
                error_msg = "未配置 Express API Key，请检查中转配置。"
                print(f"ERROR: {error_msg}")
                return JSONResponse(status_code=401, content=create_openai_error_response(401, error_msg, "authentication_error"))

            total_keys = len(ordered_keys)
            max_rounds = app_config.RETRY_429_ROUNDS
            record.round_limit = max_rounds
            last_error: Optional[Exception] = None
            disconnected = False
            unavailable = set()

            for round_idx in range(max_rounds):
                round_saw_transient = False
                # Cooldowns are shared by concurrent requests, never across models.
                eligible = [idx for idx, _ in ordered_keys if idx not in unavailable]
                if not eligible:
                    break
                delay, code = cooldowns.earliest(base_model_name, eligible)
                if delay > app_config.RETRY_429_MAX_DELAY_SECONDS:
                    return _limited_response(delay, code)
                if delay > 0:
                    record.begin_wait(round_idx + 1, delay, code)
                    try:
                        if await _sleep_unless_disconnected(fastapi_request, delay):
                            disconnected = True
                            break
                    finally:
                        record.end_wait()
                for attempt, (original_idx, key_val) in enumerate(ordered_keys):
                    if original_idx in unavailable:
                        continue
                    if not request.stream and await fastapi_request.is_disconnected():
                        disconnected = True
                        break

                    async def call_express():
                        client = await _build_express_client(
                            key_val, base_model_name, request.model, attempt, total_keys, original_idx)
                        return await call_gemini(client)

                    try:
                        result = await _with_reconnects(
                            fastapi_request, record, call_express, express_round=round_idx + 1,
                            cooldown_key=(base_model_name, original_idx))
                        if result is not None:
                            return result
                        round_saw_transient = True
                    except Exception as e:
                        last_error = e
                        is_transient = _is_transient_express_error(e)
                        if is_transient:
                            round_saw_transient = True
                            delay = max(backoff(round_idx), retry_after(e))
                            code = http_code(e)
                            cooldowns.pause(base_model_name, original_idx, delay, code)
                            if code == 429:
                                record.limits += 1
                        elif _is_retryable_express_error(e):
                            unavailable.add(original_idx)
                        print(f"WARNING: Round {round_idx + 1}/{max_rounds} Attempt {attempt + 1}/{total_keys} failed for Express key index {original_idx}: {e}")
                        if not _is_retryable_express_error(e):
                            disconnected = False
                            round_saw_transient = False
                            break
                        if attempt + 1 < total_keys:
                            print("INFO: Failing over to next Express API key...")

                if disconnected or not round_saw_transient or round_idx + 1 >= max_rounds:
                    break

            if disconnected:
                return JSONResponse(status_code=499, content=create_openai_error_response(499, "Client disconnected during auto-retry.", "client_closed_request"))
            if last_error is None or _is_transient_express_error(last_error):
                active_keys = [i for i, _ in ordered_keys if i not in unavailable]
                delay, code = cooldowns.earliest(base_model_name, active_keys)
                if last_error is not None and not delay:
                    code = http_code(last_error)
                return _limited_response(delay, code)
            raise last_error if last_error else RuntimeError("All Express API keys failed.")

        print(f"INFO: Model '{request.model}' is an SA credential request for Gemini. Attempting SA credentials.")

        async def call_sa():
            credentials, project = credential_manager_instance.get_credentials()
            if not (credentials and project):
                error_msg = "未加载服务账号凭据。仅使用 Express Key 时，请选择带 [EXPRESS] 前缀的模型。"
                return JSONResponse(status_code=401, content=create_openai_error_response(401, error_msg, "authentication_error"))
            client = genai.Client(vertexai=True, credentials=credentials, project=project, location="global")
            return await call_gemini(client)

        return await _with_reconnects(fastapi_request, record, call_sa)

    except Exception as e:
        error_msg = f"Unexpected error in chat_completions endpoint: {str(e)}"
        print(error_msg)
        return failure_response(e)
