"""Short-lived per-model, per-key backoff for Vertex Express requests."""
import json
import math
import random
import re
import time
from collections import OrderedDict
from email.utils import parsedate_to_datetime

import config


def is_limited(exc):
    # An SSE error can have its own code inside a successful HTTP response.
    code = getattr(exc, "code", None)
    if not str(code).isdigit():
        code = getattr(exc, "status_code", None) or getattr(getattr(exc, "response", None), "status_code", None)
    if code:
        return str(code) == "429"
    return bool(re.search(r"^429\b|\bHTTP(?:/\d\.\d)? 429\b|\bRESOURCE_EXHAUSTED\b", str(exc)))


def retry_after(exc):
    headers = getattr(getattr(exc, "response", None), "headers", {}) or {}
    value = headers.get("Retry-After") or headers.get("retry-after")
    if value:
        try:
            seconds = float(value)
            if math.isfinite(seconds):
                return max(0, seconds)
        except (ValueError, TypeError):
            try:
                return max(0, parsedate_to_datetime(value).timestamp() - time.time())
            except (ValueError, TypeError, OverflowError):
                pass
    data = getattr(exc, "details", None)
    # Express can embed the Google error object in a JSON-encoded message.
    if isinstance(data, dict) and isinstance(data.get("message"), str) and not data.get("details"):
        try:
            data = json.loads(data["message"])
        except (ValueError, RecursionError):
            pass
    if isinstance(data, dict):
        data = data.get("error", data)
        if isinstance(data, dict) and isinstance(data.get("details"), list):
            for detail in data["details"]:
                if isinstance(detail, dict):
                    match = re.fullmatch(r"(\d+(?:\.\d+)?)s", str(detail.get("retryDelay")))
                    if match and math.isfinite(float(match[1])):
                        return float(match[1])
    return 0


def backoff(round_index):
    delay = config.RETRY_429_DELAY_SECONDS * 1.5 ** min(round_index, 30)
    return min(config.RETRY_429_MAX_DELAY_SECONDS, delay * random.uniform(0.85, 1.15))


class Cooldowns:
    def __init__(self):
        self.until = OrderedDict()

    def pause(self, model, index, seconds, code=429):
        key = (model, index)
        deadline = time.monotonic() + seconds
        if self.until.get(key, (0,))[0] < deadline:
            self.until[key] = (deadline, code)
        self.until.move_to_end(key)
        if len(self.until) > 256:
            self.until.popitem(last=False)

    def remaining(self, model, index):
        key = (model, index)
        delay = self.until.get(key, (0,))[0] - time.monotonic()
        if delay <= 0:
            self.until.pop(key, None)
            return 0
        return delay

    def earliest(self, model, indices):
        return min((self.remaining(model, i), self.until.get((model, i), (0, 429))[1]) for i in indices)


cooldowns = Cooldowns()
