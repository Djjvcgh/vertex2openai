"""Shared advice for the API and dashboard. Never persist exception messages."""
import re
import socket
import ssl

import aiohttp
import httpx
from fastapi.responses import JSONResponse


GUIDE = {
    "400": ("请求被拒 400", "检查模型支持的参数和工具格式。上下文过长时，缩短历史再试。"),
    "401": ("认证失败 401", "检查中转配置的上游 Key 或服务账号凭据是否有效。"),
    "403": ("权限不足 403", "检查项目是否已启用 API，以及账号是否有模型访问权限。"),
    "404": ("资源不存在 404", "刷新模型列表，核对模型名称、地区和资源地址。"),
    "407": ("代理认证 407", "检查代理账号、密码和认证设置。"),
    "408": ("请求超时 408", "检查网络并缩短请求后重试。"),
    "413": ("请求过大 413", "减少历史消息或附件大小后重试。"),
    "422": ("格式错误 422", "检查消息字段、参数类型和工具定义。"),
    "429": ("限流 429", "降低并发，稍后重试。持续出现时检查模型配额。"),
    "stream_429": ("出字后 429", "已停止自动重试。等限流缓解后再续写。"),
    "500": ("服务错误 500", "稍后重试。若仅此模型反复报错，可先换模型。"),
    "502": ("网关错误 502", "网关未能正常获取上游响应。稍后重试，持续出现时检查网关和网络。"),
    "503": ("服务繁忙 503", "上游暂时不可用，请稍后重试或换模型。"),
    "504": ("上游超时 504", "缩短上下文或减少输出长度，检查超时设置后重试。"),
    "disconnect": ("首字前断连", "网络或代理可能不稳定。如使用代理，建议更换节点后重试。"),
    "stream_disconnect": ("出字后断连", "已保留收到的内容。如使用代理，建议更换节点后续写。"),
    "proxy": ("代理连接失败", "检查代理是否运行、端口是否正确，或更换节点后重试。"),
    "connect": ("连接失败", "检查网络连接。如使用代理，尝试更换节点后重试。"),
    "dns": ("域名解析失败", "检查 DNS 设置和代理的域名解析是否正常。"),
    "tls": ("证书或 TLS 异常", "检查设备时间、受信任的证书和代理的 HTTPS 设置。"),
    "blocked": ("内容拦截", "模型明确返回内容过滤信号，请检查输入和附件。"),
    "tool": ("工具调用异常", "检查工具定义与模型兼容性，可暂时关闭工具调用做对照。"),
    "length": ("长度截断", "可继续生成，或在模型允许的范围内提高输出上限。"),
    "empty": ("空回复", "检查工具调用和思考设置，尝试用简短消息测试。"),
    "error": ("未分类异常", "查看 Termux 中对应时间的错误类型，排查中转配置和响应格式。"),
}

_STATUSES = {
    "INVALID_ARGUMENT": 400, "FAILED_PRECONDITION": 400, "UNAUTHENTICATED": 401,
    "PERMISSION_DENIED": 403, "NOT_FOUND": 404, "RESOURCE_EXHAUSTED": 429,
    "INTERNAL": 500, "UNAVAILABLE": 503, "DEADLINE_EXCEEDED": 504,
}


class ToolError(ValueError):
    """Gemini explicitly failed to produce the requested tool call."""


class ContentBlocked(ValueError):
    """An explicit prompt or candidate filter signal."""


def http_code(exc):
    # SDK errors inside SSE can have a different code from the enclosing HTTP 200.
    for value in (getattr(exc, "code", None), getattr(exc, "status_code", None),
                  getattr(exc, "status", None), getattr(getattr(exc, "response", None), "status_code", None)):
        if re.fullmatch(r"[45]\d\d", str(value)):
            return int(value)
    status = getattr(exc, "status", None)
    if isinstance(status, str) and status in _STATUSES:
        return _STATUSES[status]
    # Only use a leading status, never numbers in transfer errors or request details.
    msg = str(exc).strip()
    match = re.match(r"^(?:HTTP(?:/\d(?:\.\d)?)? |Error code: )?([45]\d\d)\b", msg)
    if match:
        return int(match[1])
    return _STATUSES.get(re.split(r"[\s:]", msg, maxsplit=1)[0])


def classify(exc):
    if isinstance(exc, ContentBlocked):
        return "blocked"
    if isinstance(exc, ToolError):
        return "tool"
    code = http_code(exc)
    if code:
        return str(code)
    cause = exc
    fallback = "error"
    for _ in range(8):
        if cause is None:
            break
        if isinstance(cause, (ssl.SSLError, aiohttp.ClientSSLError, aiohttp.ServerFingerprintMismatch)):
            return "tls"
        if isinstance(cause, socket.gaierror) or isinstance(getattr(cause, "os_error", None), socket.gaierror):
            return "dns"
        if isinstance(cause, (aiohttp.ClientHttpProxyError, aiohttp.ClientProxyConnectionError, httpx.ProxyError)):
            return "407" if http_code(cause) == 407 else "proxy"
        if isinstance(cause, (aiohttp.ClientConnectorError, httpx.ConnectError, ConnectionRefusedError)):
            fallback = "connect"
        cause = cause.__cause__
    return fallback


def create_openai_error_response(status_code, message, error_type):
    return {"error": {"message": message, "type": error_type, "code": status_code, "param": None}}


_TYPES = {
    "401": "authentication_error", "403": "permission_error", "429": "rate_limit_error",
    "disconnect": "upstream_disconnect", "blocked": "content_filter", "tool": "tool_error",
    "error": "relay_error", "proxy": "proxy_error", "connect": "connection_error",
    "tls": "tls_error", "dns": "dns_error",
}
_BY_TYPE = {v: k for k, v in _TYPES.items()}


def error_status(error):
    if not isinstance(error, dict):
        return "error"
    kind = error.get("type")
    if isinstance(kind, str) and kind in _BY_TYPE:
        return _BY_TYPE[kind]
    code = str(error.get("code"))
    if re.fullmatch(r"[45]\d\d", code):
        return code
    return str(_STATUSES.get(str(error.get("status")), "error"))


def failure(status, *, delay=None):
    code = int(status) if status.isdigit() else {
        "blocked": 400, "tool": 502, "error": 500,
    }.get(status, 502)
    kind = _TYPES.get(status, "invalid_request_error" if code < 500 else "server_error")
    label, hint = GUIDE.get(status, (f"HTTP {code}", "核对请求和服务配置后重试。"))
    message = f"{label}。{hint}"
    if delay:
        message += f" 建议至少等待 {delay} 秒。"
    return create_openai_error_response(code, message, kind)


def failure_response(exc):
    payload = failure(classify(exc))
    return JSONResponse(status_code=payload["error"]["code"], content=payload)
