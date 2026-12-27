import http.client
import json
import os
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import metadata
from typing import Any
from unittest import mock

from piton import (
    NonRetryableError,
    PitonClient,
    Resume,
    Step,
    StepContext,
    Workflow,
    sleep,
    wait_for_signal,
)


class PitonPythonSDKTest(unittest.TestCase):
    def use_origin(self, origin: str) -> None:
        override = mock.patch("piton.client._API_ORIGIN", origin)
        override.start()
        self.addCleanup(override.stop)

    def test_client_identity_does_not_read_hostname(self):
        with mock.patch("socket.gethostname", side_effect=AssertionError("hostname accessed")):
            self.assertNotEqual(PitonClient().worker_id, PitonClient().worker_id)

    def test_register_api_and_worker_lifecycle(self) -> None:
        lock = threading.Lock()
        state: dict[str, Any] = {
            "registered": None,
            "reports": [],
            "auth_headers": [],
            "user_agents": set(),
            "poll_count": 0,
            "polls": [],
        }

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def _read_json(self) -> dict[str, Any]:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0:
                    return {}
                return json.loads(self.rfile.read(length).decode("utf-8"))

            def _write_json(self, code: int, payload: dict[str, Any]) -> None:
                ok = code == 200
                envelope = {
                    "code": 0 if ok else 15001,
                    "message": "ok" if ok else "not found",
                    "ttl": 1,
                    "data": payload,
                }
                raw = json.dumps(envelope).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:  # noqa: N802
                with lock:
                    state["auth_headers"].append(self.headers.get("Authorization"))
                    state["user_agents"].add(self.headers.get("User-Agent"))
                if self.path == "/api/v1/runs/wf-py-1":
                    self._write_json(
                        200, {"run": {"run_id": "wf-py-1", "status": "completed"}, "attempts": []}
                    )
                    return
                self._write_json(404, {"error": "not_found"})

            def do_POST(self) -> None:  # noqa: N802
                body = self._read_json()
                with lock:
                    state["auth_headers"].append(self.headers.get("Authorization"))
                    state["user_agents"].add(self.headers.get("User-Agent"))

                if self.path == "/api/v1/workflows":
                    with lock:
                        state["registered"] = body
                    self._write_json(200, {"type": body.get("type")})
                elif self.path == "/api/v1/runs":
                    self._write_json(200, {"run_id": "wf-py-1", "activated": True})
                elif (
                    self.path == "/api/v1/runs/wf-py-1/signal"
                    or self.path == "/api/v1/runs/wf-py-1/replay"
                ):
                    if self.path.endswith("/signal"):
                        state["signal"] = body
                    self._write_json(200, {"activated": True})
                elif self.path == "/api/v1/runs/wf-py-1/cancel":
                    self._write_json(200, {"canceled": True, "status": "canceled"})
                elif self.path == "/api/v1/workers/poll":
                    with lock:
                        state["polls"].append(body)
                        state["poll_count"] += 1
                        n = state["poll_count"]
                    if n == 1:
                        self._write_json(
                            200,
                            {
                                "task": {
                                    "run_id": "wf-py-1",
                                    "type": "ai_agent_flow",
                                    "workflow_key": "agent:1",
                                    "claim_token": "tok-1",
                                    "step_index": 0,
                                    "step_name": "plan",
                                    "attempt": 1,
                                    "timeout_ms": 5000,
                                    "input": {"prompt": "summarize"},
                                }
                            },
                        )
                    elif n == 2:
                        self._write_json(
                            200,
                            {
                                "task": {
                                    "run_id": "wf-py-1",
                                    "type": "ai_agent_flow",
                                    "workflow_key": "agent:1",
                                    "claim_token": "tok-2",
                                    "step_index": 1,
                                    "step_name": "approve",
                                    "attempt": 1,
                                    "timeout_ms": 5000,
                                }
                            },
                        )
                    elif n == 3:
                        self._write_json(
                            200,
                            {
                                "task": {
                                    "run_id": "wf-py-1",
                                    "type": "ai_agent_flow",
                                    "workflow_key": "agent:1",
                                    "claim_token": "tok-3",
                                    "step_index": 2,
                                    "step_name": "backoff",
                                    "attempt": 1,
                                    "resume": {
                                        "kind": "signal",
                                        "signal_id": "s",
                                        "payload": {"approved": False},
                                    },
                                    "timeout_ms": 5000,
                                }
                            },
                        )
                    elif n == 4:
                        self._write_json(
                            200,
                            {
                                "task": {
                                    "run_id": "wf-py-1",
                                    "type": "ai_agent_flow",
                                    "workflow_key": "agent:1",
                                    "claim_token": "tok-4",
                                    "step_index": 3,
                                    "step_name": "fatal",
                                    "attempt": 1,
                                    "timeout_ms": 5000,
                                }
                            },
                        )
                    else:
                        self._write_json(200, {"task": None})
                elif self.path == "/api/v1/workers/report":
                    with lock:
                        state["reports"].append(body)
                    self._write_json(200, {"ok": True})
                else:
                    self._write_json(404, {"error": "not_found"})

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = server.server_address[1]
        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        server_thread.start()
        try:
            stop = threading.Event()
            self.use_origin(f"http://127.0.0.1:{port}")
            client = PitonClient(api_key="ptn_py_key", poll_wait_ms=100)

            def plan(ctx: StepContext) -> dict[str, Any]:
                return {"plan_for": ctx.input["prompt"]}

            def approve(ctx: StepContext) -> Any:
                return wait_for_signal(
                    "human_approval", ctx.workflow_key, generation=2, checkpoint={"step": 1}
                )

            def backoff(ctx: StepContext) -> Any:
                self.assertEqual(ctx.resume, Resume("signal", "s", {"approved": False}))
                return sleep(2500, checkpoint={"tries": 1})

            def fatal(_ctx: StepContext) -> Any:
                stop.set()
                raise NonRetryableError("policy denied")

            client.register_workflow(
                Workflow(
                    type="ai_agent_flow",
                    steps=[
                        Step(name="plan", activity=plan, timeout_ms=5000, max_retry=1),
                        Step(name="approve", activity=approve, depends_on=["plan"]),
                        Step(name="backoff", activity=backoff, depends_on=["approve"]),
                        Step(name="fatal", activity=fatal, depends_on=["backoff"]),
                    ],
                )
            )

            wf_id, activated = client.start_workflow(
                "ai_agent_flow", "agent:1", {"prompt": "summarize"}
            )
            self.assertEqual(wf_id, "wf-py-1")
            self.assertTrue(activated)

            got = client.get_workflow("wf-py-1")
            self.assertEqual(got["run"]["run_id"], "wf-py-1")
            self.assertTrue(
                client.deliver_signal(
                    "wf-py-1", "human_approval", "agent:1", 2, payload={"approved": False}
                )
            )
            self.assertEqual(state["signal"]["payload"], {"approved": False})
            self.assertTrue(client.replay_workflow("wf-py-1"))
            self.assertEqual(client.cancel_workflow("wf-py-1"), (True, "canceled"))

            client.run_worker(concurrency=1, stop_event=stop)

            with lock:
                self.assertEqual(state["registered"]["type"], "ai_agent_flow")
                self.assertGreater(len(state["polls"]), 1)
                for poll in state["polls"]:
                    self.assertFalse("hostname" in poll)
                    self.assertEqual(poll["worker_id"], client.worker_id)
                self.assertRegex(client.worker_id, r"^py-[0-9a-f]{32}$")
                reports = state["reports"]
                self.assertEqual(len(reports), 4)
                self.assertTrue(
                    all(r.get("run_id") == "wf-py-1" and "workflow_id" not in r for r in reports)
                )
                self.assertEqual(reports[0]["action"], "complete")
                self.assertEqual(reports[0]["output"], {"plan_for": "summarize"})
                self.assertEqual(reports[1]["action"], "wait_signal")
                self.assertEqual(reports[1]["signal_type"], "human_approval")
                self.assertEqual(reports[1]["generation"], 2)
                self.assertEqual(reports[2]["action"], "sleep")
                self.assertEqual(reports[2]["sleep_ms"], 2500)
                self.assertEqual(reports[3]["action"], "fail")
                self.assertTrue(reports[3]["non_retryable"])
                self.assertNotIn("error", reports[3])
                try:
                    version = metadata.version("piton-sdk")
                except metadata.PackageNotFoundError:
                    version = "0.0.0-dev"
                self.assertEqual(state["user_agents"], {f"Piton-Python-SDK/{version}"})
                self.assertTrue(all(h == "Bearer ptn_py_key" for h in state["auth_headers"]))
        finally:
            server.shutdown()
            server.server_close()

    def test_heartbeat_stops_when_step_timeout_expires(self) -> None:
        lock = threading.Lock()
        heartbeats = 0
        release = threading.Event()

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def do_POST(self) -> None:
                nonlocal heartbeats
                length = int(self.headers.get("Content-Length", "0"))
                if length:
                    self.rfile.read(length)
                if self.path == "/api/v1/workers/heartbeat":
                    with lock:
                        heartbeats += 1
                    payload = {"code": 0, "message": "ok", "data": {"renewed": True}}
                else:
                    payload = {"code": 0, "message": "ok", "data": {"status": "running"}}
                raw = json.dumps(payload).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            self.use_origin(f"http://127.0.0.1:{port}")
            client = PitonClient(heartbeat_interval_s=0.015)
            client._workflows["stuck"] = {"hang": lambda _ctx: release.wait(timeout=5.0)}
            worker_thread = threading.Thread(
                target=client._execute_task,
                args=(
                    {
                        "run_id": "wf-1",
                        "type": "stuck",
                        "claim_token": "tok-1",
                        "step_index": 0,
                        "step_name": "hang",
                        "timeout_ms": 60,
                    },
                ),
                daemon=True,
            )
            worker_thread.start()
            time.sleep(0.11)
            with lock:
                after_timeout = heartbeats
            self.assertGreaterEqual(after_timeout, 1)
            time.sleep(0.10)
            with lock:
                self.assertEqual(heartbeats, after_timeout)
            release.set()
            worker_thread.join(timeout=2.0)
        finally:
            release.set()
            server.shutdown()
            server.server_close()

    def test_stop_event_interrupts_long_poll_promptly(self) -> None:
        release = threading.Event()
        entered = threading.Event()

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                if length:
                    self.rfile.read(length)
                if self.path == "/api/v1/workers/poll":
                    entered.set()
                    release.wait(timeout=10.0)
                raw = json.dumps({"code": 0, "message": "ok", "data": {"task": None}}).encode(
                    "utf-8"
                )
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                except OSError:
                    pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            self.use_origin(f"http://127.0.0.1:{port}")
            client = PitonClient(poll_wait_ms=10_000)
            client._workflows["flow"] = {"a": lambda _ctx: "ok"}
            stop = threading.Event()
            t = threading.Thread(
                target=client.run_worker,
                kwargs={"concurrency": 4, "stop_event": stop},
                daemon=True,
            )
            t.start()
            self.assertTrue(entered.wait(timeout=2.0))
            started_stop = time.monotonic()
            stop.set()
            t.join(timeout=2.0)
            self.assertFalse(t.is_alive(), "run_worker must abort blocked long-polls promptly")
            self.assertLess(time.monotonic() - started_stop, 1.5)
        finally:
            release.set()
            server.shutdown()
            server.server_close()

    def test_unserializable_output_reports_failure_cleanly(self) -> None:
        reports: list[dict[str, Any]] = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
                if self.path == "/api/v1/workers/report":
                    reports.append(body)
                raw = json.dumps({"code": 0, "message": "ok", "data": {"status": "failed"}}).encode(
                    "utf-8"
                )
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            self.use_origin(f"http://127.0.0.1:{port}")
            client = PitonClient()
            client._workflows["bad"] = {"step": lambda _ctx: object()}
            client._execute_task(
                {
                    "run_id": "wf-1",
                    "type": "bad",
                    "claim_token": "tok-1",
                    "step_index": 0,
                    "step_name": "step",
                    "timeout_ms": 5000,
                }
            )
            self.assertEqual(len(reports), 1)
            self.assertEqual(reports[0]["action"], "fail")
            self.assertTrue(reports[0]["non_retryable"])
            self.assertNotIn("error", reports[0])
        finally:
            server.shutdown()
            server.server_close()

    def test_poll_request_uses_http_proxy(self) -> None:
        seen: list[str] = []

        class ProxyHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                if length:
                    self.rfile.read(length)
                seen.append(self.path)
                raw = json.dumps(
                    {"code": 0, "message": "ok", "ttl": 1, "data": {"task": None}}
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        proxy = ThreadingHTTPServer(("127.0.0.1", 0), ProxyHandler)
        proxy_port = proxy.server_address[1]
        threading.Thread(target=proxy.serve_forever, daemon=True).start()
        try:
            self.use_origin("http://piton.invalid:4567")
            client = PitonClient()
            env = {
                "HTTP_PROXY": f"http://127.0.0.1:{proxy_port}",
                "http_proxy": f"http://127.0.0.1:{proxy_port}",
                "NO_PROXY": "",
                "no_proxy": "",
            }
            with mock.patch.dict(os.environ, env):
                resp = client._poll_request({"workflow_types": ["x"]}, threading.Event())
            self.assertEqual(resp, {"task": None})
            self.assertEqual(len(seen), 1)
            self.assertTrue(
                seen[0].startswith("http://piton.invalid:4567/api/v1/workers/poll"),
                f"proxy received unexpected target {seen[0]!r}",
            )
        finally:
            proxy.shutdown()
            proxy.server_close()

    def test_stop_during_connect_does_not_send_poll(self) -> None:
        sent = threading.Event()

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def do_POST(self) -> None:  # noqa: N802
                sent.set()
                length = int(self.headers.get("Content-Length", "0"))
                if length:
                    self.rfile.read(length)
                raw = json.dumps(
                    {"code": 0, "message": "ok", "ttl": 1, "data": {"task": None}}
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        entered = threading.Event()
        release = threading.Event()
        original_connect = http.client.HTTPConnection.connect

        def slow_connect(conn: http.client.HTTPConnection) -> None:
            entered.set()
            release.wait(timeout=2.0)
            original_connect(conn)

        try:
            self.use_origin(f"http://127.0.0.1:{port}")
            client = PitonClient()
            stop = threading.Event()
            result: dict[str, Any] = {}

            def poll() -> None:
                try:
                    result["resp"] = client._poll_request({"workflow_types": ["x"]}, stop)
                except Exception as exc:  # noqa: BLE001
                    result["error"] = exc

            with mock.patch.object(http.client.HTTPConnection, "connect", slow_connect):
                thread = threading.Thread(target=poll, daemon=True)
                thread.start()
                self.assertTrue(entered.wait(timeout=2.0))
                stop.set()
                client._abort_polls()
                release.set()
                thread.join(timeout=2.0)
                self.assertFalse(thread.is_alive(), "poll thread must finish after stop")
            self.assertFalse(sent.is_set(), "poll request must not be sent after stop")
            self.assertIn("error", result)
        finally:
            release.set()
            server.shutdown()
            server.server_close()

    def test_v1_encoded_segments_and_wire(self) -> None:
        paths: list[str] = []
        tenant_headers: list[str | None] = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def do_GET(self) -> None:
                self.reply()

            def do_POST(self) -> None:
                self.reply()

            def do_PUT(self) -> None:
                self.reply()

            def reply(self) -> None:
                paths.append(f"{self.command} {self.path}")
                tenant_headers.append(self.headers.get("X-Tenant-ID"))
                data = (
                    {"run_id": "run-1", "activated": True}
                    if self.command == "POST"
                    else {"run": {"run_id": "id/part?"}, "attempts": []}
                )
                raw = json.dumps({"code": 0, "message": "ok", "data": data}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            self.use_origin(f"http://127.0.0.1:{server.server_address[1]}")
            client = PitonClient(api_key="key")
            client.set_alias("order/blue", "canary.v1", "v1.2.0+build.3")
            self.assertEqual(client.start_workflow("订单处理", "order/2026/客户 A#123")[0], "run-1")
            self.assertEqual(client.get_workflow("id/part?")["run"]["run_id"], "id/part?")
            self.assertEqual(
                paths,
                [
                    "PUT /api/v1/workflows/order%2Fblue/aliases/canary.v1",
                    "POST /api/v1/runs",
                    "GET /api/v1/runs/id%2Fpart%3F",
                ],
            )
            self.assertEqual(tenant_headers, [None, None, None])
        finally:
            server.shutdown()
            server.server_close()


class ReportPrivacyTest(unittest.TestCase):
    def test_failure_omits_business_error(self) -> None:
        def fail(ctx):
            raise RuntimeError("private detail")

        client = PitonClient()
        client._workflows = {"demo": {"step": fail}}
        reports = []
        client._report = reports.append
        client._execute_task(
            dict(type="demo", step_name="step", run_id="demo", claim_token="test", step_index=0)
        )
        self.assertEqual(reports[0]["action"], "fail")
        self.assertFalse(reports[0]["non_retryable"])
        self.assertEqual(
            set(reports[0]),
            {
                "workflow_id",
                "claim_token",
                "step_index",
                "action",
                "non_retryable",
                "elapsed_ms",
            },
        )


if __name__ == "__main__":
    unittest.main()
