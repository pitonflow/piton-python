from __future__ import annotations

import json
import re
from typing import Any


def _valid_request_id(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(r"req_[A-Za-z0-9]{1,64}", value) is not None


class PitonAPIError(RuntimeError):
    """Raised when the Piton server refuses a request.

    ``code`` is a business identifier, or 0 if the answer did not come from Piton, but from a proxy
    for instance. ``status`` is the HTTP status: Piton sends 200 for refused requests too, so use
    ``code``. ``body`` is the whole response.
    """

    def __init__(self, method: str, path: str, status: int, body: str) -> None:
        self.method = method
        self.path = path
        self.status = status
        self.body = body
        self.code = 0
        self.message = body
        self.reason = ""
        self.request_id = ""
        self.data: dict[str, Any] = {}

        parsed = _parse(body)
        if parsed is not None:
            self.code = parsed["code"]
            self.reason = parsed.get("reason") or ""
            self.request_id = parsed.get("request_id") or ""
            if isinstance(parsed.get("data"), dict):
                self.data = parsed["data"]
            self.message = parsed.get("message") or ""
            for error in self.data.get("errors") or []:
                if not isinstance(error, dict):
                    continue
                self.message += f"; {error.get('field', '')}: {error.get('message', '')}"
        summary = f"piton api HTTP {status}"
        if self.code:
            summary += f" code {self.code}"
        if _valid_request_id(self.request_id):
            summary += f" request_id {self.request_id}"
        super().__init__(summary)


def parse_response(method: str, path: str, status: int, body: str) -> dict[str, Any]:
    """Return the data of a successful response, or raise PitonAPIError."""
    parsed = _parse(body)
    if 200 <= status < 300 and parsed is not None and parsed["code"] == 0:
        return parsed.get("data") or {}
    raise api_error(method, path, status, body)


def api_error(method: str, path: str, status: int, body: str) -> PitonAPIError:
    from ._error_codes import ERROR_TYPES

    parsed = _parse(body)
    cls = ERROR_TYPES.get(parsed["code"], PitonAPIError) if parsed else PitonAPIError
    return cls(method, path, status, body)


def _parse(body: str) -> dict[str, Any] | None:
    try:
        parsed = json.loads(body)
    except ValueError:
        return None
    if isinstance(parsed, dict) and type(parsed.get("code")) is int:
        return parsed
    return None
