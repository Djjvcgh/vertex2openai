import asyncio
import json
import math
import random
import time
import anyio
from typing import Any, Dict, List, Optional, Tuple
from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, StreamingResponse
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
    create_openai_error_response,
    execute_gemini_call,
)
from openai_handler import OpenAIDirectHandler
from project_id_discovery import discover_project_id
import config as app_config
import metrics
import relay
from limits import backoff, cooldowns, is_limited, retry_after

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

_TRANSIENT_MARKERS = (
    "429",
    "RESOURCE_EXHAUSTED",
    "503",
    "UNAVAILABLE",
    "504",
    "DEADLINE_EXCEEDED",
)

_RETRYABLE_MARKERS = _TRANSIENT_MARKERS + (
    "401",
    "UNAUTHENTICATED",
    "403",
    "PERMISSION_DENIED",
)


def _is_transient_express_error(exc: Exception) -> bool:
    """Return True for rate-limit / temporary upstream errors worth retrying after backoff."""
    if getattr(exc, "code", None):
        return str(exc.code) in ("429", "503", "504")
    msg = str(exc)
    if "400" in msg and "INVALID_ARGUMENT" in msg:
        return False
    return any(marker in msg for marker in _TRANSIENT_MARKERS)


def _is_retryable_express_error(exc: Exception) -> bool:
    """Return True when an Express request failure warrants failing over to the next key."""
    if getattr(exc, "code", None):
        return _is_transient_express_error(exc) or str(exc.code) in ("401", "403")
    msg = str(exc)
    if "400" in msg and "INVALID_ARGUMENT" in msg:
        return False
    return any(marker in msg for marker in _RETRYABLE_MARKERS)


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
    if code == 502:
        return JSONResponse(status_code=502, headers={"Retry-After": str(seconds)},
                            content=create_openai_error_response(
                                502, "首字前上游连接中断，重试未成功。请检查网络或代理。", "upstream_disconnect"))
    reason = "暂时限流" if code == 429 else "暂时不可用"
    return JSONResponse(
        status_code=code, headers={"Retry-After": str(seconds)},
        content=create_openai_error_response(
            code, f"Vertex Express {code}：当前模型{reason}，建议 {seconds} 秒后重试。",
            "rate_limit_error" if code == 429 else "server_error",
        ),
    )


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

        err_msg = f"All auto-mode attempts failed for model {request.model}. Last error: {last_err}"
        if not request.stream and last_err:
            return JSONResponse(status_code=500, content=create_openai_error_response(500, err_msg, "server_error"))
        if request.stream:
            async def final_auto_error_stream():
                err_content = create_openai_error_response(500, err_msg, "server_error")
                yield f"data: {json.dumps(err_content)}\n\n"
                yield "data: [DONE]\n\n"
            return StreamingResponse(final_auto_error_stream(), media_type="text/event-stream")
        return JSONResponse(status_code=500, content=create_openai_error_response(500, "All auto-mode attempts failed without specific error.", "server_error"))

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


@router.post("/v1/chat/completions")
async def chat_completions(fastapi_request: Request, request: OpenAIRequest, api_key: str = Depends(get_api_key)):
    record = metrics.begin(request.model)
    fastapi_request.state.live = bool(request.stream)

    async def open_response():
        # Native Express consumes its shared retry budget in _dispatch. Other
        # backends propagate transport failures here, before visible output.
        for index in range(app_config.RETRY_429_ROUNDS):
            try:
                return await _dispatch(fastapi_request, request, record)
            except Exception as exc:
                if not relay.disconnected(exc):
                    raise
                delay = backoff(index)
                if record:
                    record.disconnects += 1
                if index + 1 >= app_config.RETRY_429_ROUNDS:
                    return _limited_response(delay, 502)
                if record:
                    record.begin_wait(index + 2, delay, 502)
                try:
                    if await _sleep_unless_disconnected(fastapi_request, delay):
                        return JSONResponse(status_code=499, content=create_openai_error_response(
                            499, "Client disconnected during retry.", "client_closed_request"))
                finally:
                    if record:
                        record.end_wait()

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

        if record and (is_openai_direct_model or not is_express_model_request):
            record.attempts += 1
            record.round = record.attempts
            record.round_limit = app_config.RETRY_429_ROUNDS

        if is_openai_direct_model:
            if is_express_model_request:
                openai_handler = OpenAIDirectHandler(express_key_manager=express_key_manager_instance)
            else:
                openai_handler = OpenAIDirectHandler(credential_manager=credential_manager_instance)
            return await relay.prime(await openai_handler.process_request(
                request, base_model_name, is_express=is_express_model_request, is_openai_search=is_openai_search_model))

        gen_config_dict = create_generation_config(request)
        _configure_thinking(
            gen_config_dict=gen_config_dict,
            base_model_name=base_model_name,
            thinking_level_suffix=thinking_level_suffix,
            is_nothinking_model=is_nothinking_model,
            is_max_thinking_model=is_max_thinking_model,
            reasoning_effort=getattr(request, "reasoning_effort", None),
        )

        if is_express_model_request:
            ordered_keys = _get_ordered_express_keys(express_key_manager_instance)
            if not ordered_keys:
                error_msg = f"Model '{request.model}' is an Express model and requires an Express API key, but none are configured."
                print(f"ERROR: {error_msg}")
                return JSONResponse(status_code=401, content=create_openai_error_response(401, error_msg, "authentication_error"))

            total_keys = len(ordered_keys)
            max_rounds = app_config.RETRY_429_ROUNDS
            if record:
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
                    if record:
                        record.begin_wait(round_idx + 1, delay, code)
                    try:
                        if await _sleep_unless_disconnected(fastapi_request, delay):
                            disconnected = True
                            break
                    finally:
                        if record:
                            record.end_wait()
                for attempt, (original_idx, key_val) in enumerate(ordered_keys):
                    if original_idx in unavailable:
                        continue
                    if cooldowns.remaining(base_model_name, original_idx) > 0:
                        round_saw_transient = True
                        continue
                    if not request.stream and await fastapi_request.is_disconnected():
                        disconnected = True
                        break
                    client_to_use = None
                    try:
                        if record:
                            record.round = round_idx + 1
                            record.attempts += 1
                        client_to_use = await _build_express_client(key_val, base_model_name, request.model, attempt, total_keys, original_idx)
                        response = await _invoke_gemini_request(
                            client_to_use=client_to_use,
                            base_model_name=base_model_name,
                            gen_config_dict=gen_config_dict,
                            request=request,
                            is_auto_model=is_auto_model,
                            is_grounded_search=is_grounded_search,
                            is_encrypted_model=is_encrypted_model,
                            is_encrypted_full_model=is_encrypted_full_model,
                        )
                        response = await relay.prime(response)
                        response.background = BackgroundTask(_close_client, client_to_use)
                        client_to_use = None
                        return response
                    except Exception as e:
                        last_error = e
                        network = relay.disconnected(e)
                        is_transient = network or _is_transient_express_error(e)
                        if is_transient:
                            round_saw_transient = True
                            delay = max(backoff(round_idx), retry_after(e))
                            code = 502 if network else (429 if is_limited(e) else 503)
                            cooldowns.pause(base_model_name, original_idx, delay, code)
                            if record and network:
                                record.disconnects += 1
                            elif record and code == 429:
                                record.limits += 1
                        elif _is_retryable_express_error(e):
                            unavailable.add(original_idx)
                        print(f"WARNING: Round {round_idx + 1}/{max_rounds} Attempt {attempt + 1}/{total_keys} failed for Express key index {original_idx}: {e}")
                        if not network and not _is_retryable_express_error(e):
                            disconnected = False
                            round_saw_transient = False
                            break
                        if attempt + 1 < total_keys:
                            print("INFO: Failing over to next Express API key...")
                    finally:
                        if client_to_use is not None:
                            await _close_client(client_to_use)

                if disconnected or not round_saw_transient or round_idx + 1 >= max_rounds:
                    break

            if disconnected:
                return JSONResponse(status_code=499, content=create_openai_error_response(499, "Client disconnected during auto-retry.", "client_closed_request"))
            if last_error is None or relay.disconnected(last_error) or _is_transient_express_error(last_error):
                active_keys = [i for i, _ in ordered_keys if i not in unavailable]
                delay, code = cooldowns.earliest(base_model_name, active_keys)
                if last_error is not None and not delay:
                    code = 502 if relay.disconnected(last_error) else (429 if is_limited(last_error) else 503)
                return _limited_response(delay, code)
            raise last_error if last_error else RuntimeError("All Express API keys failed.")

        print(f"INFO: Model '{request.model}' is an SA credential request for Gemini. Attempting SA credentials.")
        rotated_credentials, rotated_project_id = credential_manager_instance.get_credentials()
        if not (rotated_credentials and rotated_project_id):
            error_msg = f"Model '{request.model}' requires SA credentials for Gemini, but none are available or loaded."
            print(f"ERROR: {error_msg}")
            return JSONResponse(status_code=401, content=create_openai_error_response(401, error_msg, "authentication_error"))

        client_to_use = genai.Client(vertexai=True, credentials=rotated_credentials, project=rotated_project_id, location="global")
        print(f"INFO: Using SA credential for Gemini model {request.model} (project: {rotated_project_id})")
        try:
            response = await relay.prime(await _invoke_gemini_request(
                client_to_use, base_model_name, gen_config_dict, request, is_auto_model,
                is_grounded_search, is_encrypted_model, is_encrypted_full_model))
        except BaseException:
            await _close_client(client_to_use)
            raise
        response.background = BackgroundTask(_close_client, client_to_use)
        return response

    except Exception as e:
        if relay.disconnected(e):
            raise
        error_msg = f"Unexpected error in chat_completions endpoint: {str(e)}"
        print(error_msg)
        return JSONResponse(status_code=500, content=create_openai_error_response(500, error_msg, "server_error"))
