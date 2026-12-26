from __future__ import annotations

import json
from typing import Any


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

        where = f"{status}"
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
            where = f"code {self.code}"
        super().__init__(f"piton api {method} {path} ({where}): {self.message}")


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
