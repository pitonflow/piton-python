from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import http.client
import inspect
import json
import logging
import socket
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum
from importlib import metadata
from typing import TYPE_CHECKING, Any, Generic

from . import limits, typed
from .codec import PayloadCodec
from .errors import PitonAPIError, _valid_request_id, api_error, parse_response

if TYPE_CHECKING:
    # Type checkers bundle typing_extensions, so nobody has to install it.
    from typing_extensions import TypeVar

    InputT = TypeVar("InputT", default=dict[str, Any])
else:
    from typing import TypeVar

    InputT = TypeVar("InputT")

logger = logging.getLogger("piton.sdk")

try:
    _SDK_VERSION = metadata.version("piton-sdk")
except metadata.PackageNotFoundError:
    _SDK_VERSION = "0.0.0-dev"

_API_ORIGIN = "https://pitonflow.com"
_USER_AGENT = f"Piton-Python-SDK/{_SDK_VERSION}"


def _log_failure(level: int, event: str, exc: Exception, *, worker: int | None = None) -> None:
    # Do not pass exception objects to handlers, even as deferred formatting arguments.
    fields: dict[str, int | str] = {}
    if worker is not None:
        fields["worker"] = worker
    if isinstance(exc, PitonAPIError):
        if type(exc.status) is int:
            fields["status"] = exc.status
        if type(exc.code) is int and exc.code:
            fields["code"] = exc.code
        if _valid_request_id(exc.request_id):
            fields["request_id"] = exc.request_id
    message = " ".join([event, *(f"{key}={value}" for key, value in fields.items())])
    logger.log(level, message, extra={"piton": fields})


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Never forward a workspace key or workflow body to a redirect target."""

    def redirect_request(self, *args: Any) -> None:
        return None


def _error_body(exc: urllib.error.HTTPError) -> str:
    with exc:
        if 300 <= exc.code < 400:
            return "redirect refused; configure the final Piton URL"
        return exc.read().decode("utf-8", errors="replace").strip()


class Priority(str, Enum):
    """Scheduling priority for a workflow run (urgent > high > normal > low > background)."""

    URGENT = "urgent"
    HIGH = "high"
    NORMAL = "normal"
    LOW = "low"
    BACKGROUND = "background"


class NonRetryableError(Exception):
    """Wrap or raise this error to instruct Piton to skip remaining retries."""


@dataclass(slots=True)
class Resume:
    """Why a step's last wait ended."""

    kind: str
    """"signal", "poll" (the poll fallback passed first) or "timer"."""
    signal_id: str = ""
    payload: Any = None
    """What the sender attached to the signal, if anything."""


@dataclass(slots=True)
class StepContext(Generic[InputT]):
    """Read-only execution context passed into a remote step activity.

    Declare the input as StepContext[Brief], where Brief is a dataclass, a TypedDict or a
    Pydantic model. input is then a Brief, and Piton refuses runs whose input does not fit.
    """

    workflow_id: str
    workflow_type: str
    workflow_key: str
    step_name: str
    attempt: int
    input: InputT = field(default_factory=dict)  # type: ignore[assignment]
    output: dict[str, Any] = field(default_factory=dict)
    checkpoint: Any = None
    resume: Resume | None = None
    """None if the step has not waited. Stays the same on a retry, until it waits again."""


@dataclass(slots=True)
class Directive:
    """Durable control-flow directive returned by an activity instead of a result."""

    outcome: str
    checkpoint: Any = None
    sleep_ms: int = 0
    signal_type: str = ""
    wait_key: str = ""
    generation: int = 0
    poll_fallback_ms: int = 0


class _LimitError(ValueError, NonRetryableError):
    """Retrying the same request cannot fix an out-of-range field."""


def _text(field: str, value: str | None, maximum: int) -> None:
    if value is not None and len(value) > maximum:
        raise _LimitError(f"{field} exceeds limit of {maximum} Unicode code points")
    if value is not None and not limits.valid_text(field, value):
        raise _LimitError(f"{field} contains unsupported characters")


def _number(field: str, value: int, maximum: int) -> None:
    if not 0 <= value <= maximum:
        raise _LimitError(f"{field} outside limits 0..{maximum}")


def _target(name: str, version: str | None, alias: str | None = None) -> None:
    _text("type", name, limits.TYPE)
    _text("version", version, limits.VERSION)
    _text("alias", alias, limits.ALIAS)


def _signal(signal_type: str, wait_key: str, signal_id: str | None = None) -> None:
    _text("signal_type", signal_type, limits.SIGNAL_TYPE)
    _text("wait_key", wait_key, limits.WAIT_KEY)
    _text("signal_id", signal_id, limits.SIGNAL_ID)


def sleep(delay_ms: int, checkpoint: Any = None) -> Directive:
    """Suspend the step for delay_ms without holding a worker or consuming retries."""
    _number("sleep_ms", delay_ms, limits.SLEEP_MS)
    return Directive(outcome="sleep", sleep_ms=int(delay_ms), checkpoint=checkpoint)


def wait_for_signal(
    signal_type: str,
    wait_key: str,
    generation: int = 1,
    checkpoint: Any = None,
    poll_fallback_ms: int = 0,
) -> Directive:
    """Suspend the step until a matching external signal is delivered."""
    _signal(signal_type, wait_key)
    _number("poll_fallback_ms", poll_fallback_ms, limits.POLL_FALLBACK_MS)
    return Directive(
        outcome="wait_signal",
        signal_type=signal_type,
        wait_key=wait_key,
        generation=generation if generation > 0 else 1,
        checkpoint=checkpoint,
        poll_fallback_ms=int(poll_fallback_ms),
    )


def yield_step(checkpoint: Any = None) -> Directive:
    """Checkpoint progress and immediately release the claim for re-entry."""
    return Directive(outcome="yield", checkpoint=checkpoint)


ActivityFunc = Callable[[StepContext], Any]


@dataclass(slots=True)
class Step:
    """One node in a remote workflow DAG."""

    name: str
    activity: ActivityFunc
    depends_on: list[str] = field(default_factory=list)
    timeout_ms: int = 30_000
    max_retry: int = 0
    on_failed: str = ""
    description: str = ""
    """Optional public description shown in the console."""


@dataclass(slots=True)
class Workflow:
    """Remote workflow definition registered with Piton Control Plane."""

    type: str
    steps: list[Step]
    version: str = ""
    """Optional immutable version key. Defaults to the computed DAG fingerprint."""
    promote: bool | None = None
    """Optional: whether to move the 'default' alias to this version."""
    description: str = ""
    """What the workflow is for. Shown in the console."""


class _APIKey:
    """Keep the raw credential out of repr, vars and string-based logging."""

    __slots__ = ("_value",)

    def __init__(self, value: str) -> None:
        self._value = value.strip()

    def __bool__(self) -> bool:
        return bool(self._value)

    def __repr__(self) -> str:
        return "[REDACTED]"

    def __format__(self, spec: str) -> str:
        return format(str(self), spec)

    def authorization(self) -> str:
        return f"Bearer {self._value}"


class PitonClient:
    """Connects a Python service to https://pitonflow.com over HTTPS."""

    def __init__(
        self,
        *,
        api_key: str | _APIKey = "",
        request_timeout_s: float = 35.0,
        lease_ms: int = 60_000,
        poll_wait_ms: int = 15_000,
        heartbeat_interval_s: float = 20.0,
        codec: PayloadCodec | None = None,
    ) -> None:
        self.api_key = api_key
        self.request_timeout_s = request_timeout_s
        _number("lease_ms", lease_ms, limits.LEASE_MS)
        _number("wait_ms", poll_wait_ms, limits.WAIT_MS)
        self.lease_ms = lease_ms
        self.poll_wait_ms = poll_wait_ms
        self.heartbeat_interval_s = heartbeat_interval_s
        self.codec = codec
        self.worker_id = f"py-{uuid.uuid4().hex}"
        self._lock = threading.RLock()
        self._workflows: dict[str, dict[str, ActivityFunc]] = {}
        self._versions: dict[str, str] = {}
        self._input_types: dict[str, Any] = {}
        self._typed_steps: set[tuple[str, str]] = set()
        self._active_polls: set[http.client.HTTPConnection] = set()

    @property
    def api_key(self) -> _APIKey:
        """A masked credential. Assign a string to replace it or an empty string to clear it."""
        return self._api_key

    @api_key.setter
    def api_key(self, value: str | _APIKey) -> None:
        self._api_key = value if isinstance(value, _APIKey) else _APIKey(value)

    def register_workflow(self, workflow: Workflow) -> None:
        """Register the workflow DAG plan with Piton and bind local activity handlers.

        The input type comes from the steps that take a StepContext[...].
        """
        if not workflow.type or not workflow.steps:
            raise ValueError("piton: workflow type and steps are required")

        _target(workflow.type, workflow.version)
        _text("description", workflow.description, limits.DESCRIPTION)
        _number("steps", len(workflow.steps), limits.STEPS)
        specs: list[dict[str, Any]] = []
        handlers: dict[str, ActivityFunc] = {}
        input_types: dict[str, Any] = {}
        for step in workflow.steps:
            _text("step.name", step.name, limits.NAME)
            _text("step.description", step.description, limits.DESCRIPTION)
            _text("step.on_failed", step.on_failed, limits.ON_FAILED)
            _number("timeout_ms", step.timeout_ms, limits.TIMEOUT_MS)
            _number("max_retry", step.max_retry, limits.MAX_RETRY)
            _number("depends_on", len(step.depends_on), limits.DEPENDS_ON)
            for dependency in step.depends_on:
                _text("dependency name", dependency, limits.NAME)
            if not step.name:
                raise ValueError("piton: step name is required")
            if not callable(step.activity):
                raise ValueError(f"piton: step {step.name!r} missing callable activity")
            spec: dict[str, Any] = {
                "name": step.name,
                "timeout_ms": step.timeout_ms if step.timeout_ms > 0 else 30_000,
            }
            if step.depends_on:
                spec["depends_on"] = list(step.depends_on)
            if step.max_retry:
                spec["max_retry"] = int(step.max_retry)
            if step.on_failed:
                spec["on_failed"] = step.on_failed
            if step.description:
                spec["description"] = step.description
            specs.append(spec)
            if (input_type := typed.input_type(step.activity, StepContext)) is not None:
                input_types[step.name] = input_type
            handlers[step.name] = step.activity

        body: dict[str, Any] = {"type": workflow.type, "steps": specs}
        if workflow.version:
            body["version"] = workflow.version
        if workflow.promote is not None:
            body["promote"] = workflow.promote
        if workflow.description:
            body["description"] = workflow.description
        input_type = next(iter(input_types.values()), None)
        if any(other is not input_type for other in input_types.values()):
            found = ", ".join(f"{step} takes {t.__name__}" for step, t in input_types.items())
            raise TypeError(
                f"piton: all steps of {workflow.type} get the same input, "
                f"but they declare different types: {found}"
            )
        if input_type is not None:
            body["input_schema"] = typed.schema(input_type)

        resp = self._request_json("POST", "/api/v1/workflows", body)
        registered_version = (
            str(resp.get("version") or "") if isinstance(resp, dict) else ""
        ) or workflow.version
        with self._lock:
            self._workflows[workflow.type] = handlers
            self._versions[workflow.type] = registered_version
            self._input_types[workflow.type] = input_type
            self._typed_steps = {s for s in self._typed_steps if s[0] != workflow.type}
            self._typed_steps |= {(workflow.type, name) for name in input_types}

    def set_alias(self, workflow_type: str, alias: str, version: str) -> None:
        """Point a mutable alias (such as 'default' or 'canary') to an existing version."""
        _target(workflow_type, version, alias)
        self._request_json(
            "PUT",
            f"/api/v1/workflows/{urllib.parse.quote(workflow_type, safe='')}/aliases/{urllib.parse.quote(alias, safe='')}",
            {"version": version},
        )

    def start_workflow(
        self,
        workflow_type: str,
        workflow_key: str,
        input_data: Any = None,
        *,
        priority: Priority | str | None = None,
        version: str | None = None,
        alias: str | None = None,
    ) -> tuple[str, bool]:
        """Start or resume a workflow run. Returns (workflow_id, activated).

        input_data is a dict or an instance of the input type. Raises InputError if this client
        registered the workflow and the input does not fit its type.
        """
        _target(workflow_type, version, alias)
        _text("workflow_key", workflow_key, limits.WORKFLOW_KEY)
        input_data = typed.to_json(input_data)
        with self._lock:
            input_type = self._input_types.get(workflow_type)
        if input_type is not None:
            typed.parse(input_type, input_data or {}, strict=True)
        wire_input: Any = input_data or {}
        if self.codec is not None and input_data is not None:
            wire_input = self.codec.encode(input_data)
        payload: dict[str, Any] = {
            "type": workflow_type,
            "workflow_key": workflow_key,
            "input": wire_input,
        }
        if priority is not None:
            payload["priority"] = (
                priority.value if isinstance(priority, Priority) else str(priority)
            )
        if version:
            payload["version"] = version
        if alias:
            payload["alias"] = alias
        resp = self._request_json("POST", "/api/v1/runs", payload)
        return str(resp["run_id"]), bool(resp.get("activated", False))

    def get_workflow(self, workflow_id: str) -> dict[str, Any]:
        """Fetch a workflow run's state and attempt history."""
        detail = self._request_json(
            "GET", f"/api/v1/runs/{urllib.parse.quote(workflow_id, safe='')}"
        )
        if self.codec is not None:
            self._decode_workflow_detail(detail)
        return detail

    def deliver_signal(
        self,
        workflow_id: str,
        signal_type: str,
        wait_key: str,
        generation: int = 1,
        payload: Any = None,
        *,
        signal_id: str | None = None,
    ) -> bool:
        """Deliver an external signal to wake a waiting workflow.

        The waiting step reads payload, any JSON value, from ctx.resume.payload.
        Reuse signal_id when retrying the same external event.
        """
        _signal(signal_type, wait_key, signal_id)
        body: dict[str, Any] = {
            "signal_type": signal_type,
            "wait_key": wait_key,
            "generation": generation,
        }
        if signal_id:
            body["signal_id"] = signal_id
        if payload is not None:
            body["payload"] = self.codec.encode(payload) if self.codec is not None else payload
        resp = self._request_json(
            "POST", f"/api/v1/runs/{urllib.parse.quote(workflow_id, safe='')}/signal", body
        )
        return bool(resp.get("activated", False))

    def replay_workflow(self, workflow_id: str) -> bool:
        """Replay failed steps of a failed workflow run."""
        resp = self._request_json(
            "POST", f"/api/v1/runs/{urllib.parse.quote(workflow_id, safe='')}/replay"
        )
        return bool(resp.get("activated", False))

    def cancel_workflow(self, workflow_id: str) -> tuple[bool, str]:
        """Cancel an active workflow run. Returns (canceled, status)."""
        resp = self._request_json(
            "POST", f"/api/v1/runs/{urllib.parse.quote(workflow_id, safe='')}/cancel"
        )
        return bool(resp.get("canceled", False)), str(resp.get("status", ""))

    def run_worker(
        self,
        concurrency: int = 4,
        *,
        stop_event: threading.Event | None = None,
    ) -> None:
        """Start concurrency long-polling worker threads until stop_event is set or Ctrl-C."""
        self._run_worker(concurrency, stop_event or threading.Event(), None)

    async def run_worker_async(
        self, concurrency: int = 4, *, stop_event: threading.Event | None = None
    ) -> None:
        """Run async activities on the caller's event loop and blocking work in threads."""
        stop = stop_event or threading.Event()
        loop = asyncio.get_running_loop()
        worker = asyncio.create_task(asyncio.to_thread(self._run_worker, concurrency, stop, loop))
        try:
            await asyncio.shield(worker)
        finally:
            stop.set()
            await worker

    def _run_worker(
        self, concurrency: int, stop: threading.Event, loop: asyncio.AbstractEventLoop | None
    ) -> None:
        if concurrency <= 0:
            concurrency = 4
        with self._lock:
            wf_types = list(self._workflows.keys())
            definitions = [
                {"type": t, "version": self._versions[t]} if self._versions.get(t) else {"type": t}
                for t in wf_types
            ]
        _number("workflow_types", len(wf_types), limits.WORKFLOW_TYPES)
        _number("definitions", len(definitions), limits.DEFINITIONS)
        _number("lease_ms", self.lease_ms, limits.LEASE_MS)
        _number("wait_ms", self.poll_wait_ms, limits.WAIT_MS)
        _text("worker_id", self.worker_id, limits.WORKER_ID)
        if not wf_types:
            raise ValueError("piton: no workflows registered")

        logger.info("worker_started concurrency=%d", concurrency)
        threads = [
            threading.Thread(
                target=self._poll_loop,
                args=(i + 1, wf_types, definitions, stop, loop),
                name=f"piton-worker-{i + 1}",
                daemon=True,
            )
            for i in range(concurrency)
        ]
        for t in threads:
            t.start()
        try:
            while not stop.is_set() and any(t.is_alive() for t in threads):
                stop.wait(timeout=0.2)
        except KeyboardInterrupt:
            stop.set()
        finally:
            stop.set()
            self._abort_polls()
            join_deadline = time.monotonic() + 5.0
            for t in threads:
                remaining = max(0.0, join_deadline - time.monotonic())
                t.join(timeout=remaining)

    def _abort_polls(self) -> None:
        with self._lock:
            conns = list(self._active_polls)
            self._active_polls.clear()
        for conn in conns:
            with contextlib.suppress(OSError):
                sock = getattr(conn, "sock", None)
                if sock is not None:
                    sock.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(Exception):
                conn.close()

    def _poll_loop(
        self,
        worker_id: int,
        wf_types: list[str],
        definitions: list[dict[str, str]],
        stop: threading.Event,
        loop: asyncio.AbstractEventLoop | None,
    ) -> None:
        while not stop.is_set():
            try:
                resp = self._poll_request(
                    {
                        "workflow_types": wf_types,
                        "definitions": definitions,
                        "lease_ms": self.lease_ms,
                        "wait_ms": self.poll_wait_ms,
                        "worker_id": self.worker_id,
                        "sdk": "python",
                    },
                    stop,
                )
            except Exception as exc:
                if stop.is_set():
                    return
                _log_failure(logging.WARNING, "poll_failed", exc, worker=worker_id)
                stop.wait(timeout=1.0)
                continue

            task = resp.get("task") if isinstance(resp, dict) else None
            if not task:
                continue
            try:
                self._execute_task(task, stop, loop)
            except Exception as exc:
                _log_failure(logging.ERROR, "task_failed", exc, worker=worker_id)

    def _execute_task(
        self,
        task: dict[str, Any],
        worker_stop: threading.Event | None = None,
        loop: asyncio.AbstractEventLoop | None = None,
    ) -> None:
        wf_type = str(task["type"])
        step_name = str(task["step_name"])
        workflow_id = str(task["run_id"])
        claim_token = str(task["claim_token"])
        _text("claim_token", claim_token, limits.CLAIM_TOKEN)
        step_index = int(task["step_index"])
        timeout_ms = int(task.get("timeout_ms") or 0)
        timeout_s = (timeout_ms / 1000.0) if timeout_ms > 0 else 30.0

        with self._lock:
            handler = self._workflows.get(wf_type, {}).get(step_name)

        if handler is None:
            self._report(
                {
                    "workflow_id": workflow_id,
                    "claim_token": claim_token,
                    "step_index": step_index,
                    "action": "fail",
                    "non_retryable": False,
                }
            )
            return

        hb_stop = threading.Event()
        started = time.monotonic()
        deadline = started + timeout_s

        def heartbeat_loop() -> None:
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or (worker_stop is not None and worker_stop.is_set()):
                    return
                wait_s = min(self.heartbeat_interval_s, remaining)
                if hb_stop.wait(timeout=wait_s):
                    return
                if time.monotonic() >= deadline or (
                    worker_stop is not None and worker_stop.is_set()
                ):
                    return
                try:
                    resp = self._request_json(
                        "POST",
                        "/api/v1/workers/heartbeat",
                        {
                            "run_id": workflow_id,
                            "claim_token": claim_token,
                            "lease_ms": self.lease_ms,
                        },
                    )
                    if isinstance(resp, dict) and resp.get("renewed") is False:
                        return
                except Exception as exc:
                    _log_failure(logging.DEBUG, "heartbeat_failed", exc)

        hb_thread = threading.Thread(target=heartbeat_loop, daemon=True)
        hb_thread.start()
        try:
            raw_input = task.get("input") or {}
            raw_output = task.get("output") or {}
            raw_checkpoint = task.get("checkpoint")
            raw_resume = task.get("resume") or {}
            signal_payload = raw_resume.get("payload")
            if self.codec is not None:
                dec_input = self.codec.decode(raw_input) if raw_input else {}
                raw_input = dec_input if isinstance(dec_input, dict) else {}
                raw_output = {k: self.codec.decode(v) for k, v in raw_output.items()}
                if raw_checkpoint is not None:
                    raw_checkpoint = self.codec.decode(raw_checkpoint)
                if signal_payload is not None:
                    signal_payload = self.codec.decode(signal_payload)
            with self._lock:
                is_typed = (wf_type, step_name) in self._typed_steps
                input_type = self._input_types.get(wf_type)
            step_input: Any = dict(raw_input)
            if is_typed:
                step_input = typed.parse(input_type, step_input)
        except Exception:
            hb_stop.set()
            self._report(
                {
                    "workflow_id": workflow_id,
                    "claim_token": claim_token,
                    "step_index": step_index,
                    "action": "fail",
                    "non_retryable": True,
                }
            )
            return

        ctx = StepContext(
            workflow_id=workflow_id,
            workflow_type=wf_type,
            workflow_key=str(task.get("workflow_key", "")),
            step_name=step_name,
            attempt=int(task.get("attempt", 0)),
            input=step_input,
            output=dict(raw_output),
            checkpoint=raw_checkpoint,
            resume=Resume(
                kind=str(raw_resume.get("kind", "")),
                signal_id=str(raw_resume.get("signal_id", "")),
                payload=signal_payload,
            )
            if raw_resume
            else None,
        )

        try:
            result = handler(ctx)
            if inspect.iscoroutine(result):
                if loop is None:
                    result.close()
                    raise NonRetryableError("async activities require run_worker_async()")
                pending = asyncio.run_coroutine_threadsafe(result, loop)
                while not pending.done():
                    if worker_stop is not None and worker_stop.is_set():
                        pending.cancel()
                        return  # Leave the interrupted claim to expire.
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        pending.cancel()
                        raise TimeoutError("activity deadline exceeded")
                    concurrent.futures.wait([pending], timeout=min(remaining, 0.1))
                result = pending.result()
        except Exception as exc:
            elapsed_ms = int((time.monotonic() - started) * 1000)
            hb_stop.set()
            self._report(
                {
                    "workflow_id": workflow_id,
                    "claim_token": claim_token,
                    "step_index": step_index,
                    "action": "fail",
                    "non_retryable": isinstance(exc, NonRetryableError),
                    "elapsed_ms": elapsed_ms,
                }
            )
            return
        finally:
            hb_stop.set()

        elapsed_ms = int((time.monotonic() - started) * 1000)
        if isinstance(result, Directive):
            try:
                _signal(result.signal_type, result.wait_key)
                _number("sleep_ms", result.sleep_ms, limits.SLEEP_MS)
                _number("poll_fallback_ms", result.poll_fallback_ms, limits.POLL_FALLBACK_MS)
                wire_cp = (
                    self.codec.encode(result.checkpoint)
                    if self.codec is not None and result.checkpoint is not None
                    else result.checkpoint
                )
                json.dumps(wire_cp)
            except Exception:
                self._report(
                    {
                        "workflow_id": workflow_id,
                        "claim_token": claim_token,
                        "step_index": step_index,
                        "action": "fail",
                        "non_retryable": True,
                        "elapsed_ms": elapsed_ms,
                    }
                )
                return
            self._report(
                {
                    "workflow_id": workflow_id,
                    "claim_token": claim_token,
                    "step_index": step_index,
                    "action": result.outcome,
                    "checkpoint": wire_cp,
                    "sleep_ms": result.sleep_ms,
                    "signal_type": result.signal_type,
                    "wait_key": result.wait_key,
                    "generation": result.generation,
                    "poll_fallback_ms": result.poll_fallback_ms,
                    "elapsed_ms": elapsed_ms,
                }
            )
            return

        try:
            wire_output = (
                self.codec.encode(result)
                if self.codec is not None and result is not None
                else result
            )
            json.dumps(wire_output)
        except Exception:
            self._report(
                {
                    "workflow_id": workflow_id,
                    "claim_token": claim_token,
                    "step_index": step_index,
                    "action": "fail",
                    "non_retryable": True,
                    "elapsed_ms": elapsed_ms,
                }
            )
            return
        self._report(
            {
                "workflow_id": workflow_id,
                "claim_token": claim_token,
                "step_index": step_index,
                "action": "complete",
                "output": wire_output,
                "elapsed_ms": elapsed_ms,
            }
        )

    def _decode_workflow_detail(self, detail: dict[str, Any]) -> None:
        if self.codec is None:
            return
        wf = detail.get("run")
        if not isinstance(wf, dict):
            return
        if wf.get("input") is not None:
            wf["input"] = self.codec.decode(wf["input"])
        if isinstance(wf.get("output"), dict):
            wf["output"] = {k: self.codec.decode(v) for k, v in wf["output"].items()}
        if isinstance(wf.get("steps"), list):
            for st in wf["steps"]:
                if not isinstance(st, dict):
                    continue
                if st.get("checkpoint") is not None:
                    st["checkpoint"] = self.codec.decode(st["checkpoint"])
                resume = st.get("resume")
                if isinstance(resume, dict) and resume.get("payload") is not None:
                    resume["payload"] = self.codec.decode(resume["payload"])

    def _report(self, payload: dict[str, Any]) -> None:
        try:
            wire_payload = {**payload, "run_id": payload["workflow_id"]}
            del wire_payload["workflow_id"]
            self._request_json("POST", "/api/v1/workers/report", wire_payload)
        except Exception as exc:
            _log_failure(logging.ERROR, "report_failed", exc)

    def _request_headers(self, *, has_body: bool) -> dict[str, str]:
        headers = {"User-Agent": _USER_AGENT}
        if has_body:
            headers["Content-Type"] = "application/json"
        key = self.api_key
        if key:
            headers["Authorization"] = key.authorization()
        return headers

    def _poll_request(self, body: dict[str, Any], stop: threading.Event) -> dict[str, Any]:
        url = f"{_API_ORIGIN}/api/v1/workers/poll"
        if stop.is_set():
            return {}

        data = json.dumps(body).encode("utf-8")
        headers = self._request_headers(has_body=True)

        lock = self._lock
        created: list[http.client.HTTPConnection] = []

        def register(conn: http.client.HTTPConnection) -> None:
            with lock:
                created.append(conn)
                if stop.is_set():
                    raise OSError("poll aborted")
                self._active_polls.add(conn)

        class TrackingHTTPConnection(http.client.HTTPConnection):
            def connect(self) -> None:
                super().connect()
                register(self)

        class TrackingHTTPSConnection(http.client.HTTPSConnection):
            def connect(self) -> None:
                super().connect()
                register(self)

        class TrackingHTTPHandler(urllib.request.HTTPHandler):
            def http_open(self, req: urllib.request.Request) -> Any:
                return self.do_open(TrackingHTTPConnection, req)

        class TrackingHTTPSHandler(urllib.request.HTTPSHandler):
            def https_open(self, req: urllib.request.Request) -> Any:
                return self.do_open(TrackingHTTPSConnection, req, context=self._context)

        opener = urllib.request.build_opener(
            _NoRedirect(), TrackingHTTPHandler(), TrackingHTTPSHandler()
        )
        req = urllib.request.Request(url, data=data, headers=headers, method="POST")
        try:
            with opener.open(req, timeout=self.request_timeout_s) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                if resp.status >= 400:
                    raise api_error("POST", "/api/v1/workers/poll", resp.status, raw.strip())
                return parse_response("POST", "/api/v1/workers/poll", resp.status, raw)
        except urllib.error.HTTPError as exc:
            raw = _error_body(exc)
            raise api_error("POST", "/api/v1/workers/poll", exc.code, raw) from exc
        finally:
            with lock:
                for conn in created:
                    self._active_polls.discard(conn)
            for conn in created:
                with contextlib.suppress(Exception):
                    conn.close()

    def _request_json(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(
            f"{_API_ORIGIN}{path}",
            data=data,
            headers=self._request_headers(has_body=data is not None),
            method=method,
        )
        try:
            with urllib.request.build_opener(_NoRedirect()).open(
                req, timeout=self.request_timeout_s
            ) as resp:
                return parse_response(method, path, resp.status, resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            err_body = _error_body(exc)
            raise api_error(method, path, exc.code, err_body) from exc
