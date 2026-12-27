import json
import logging
import threading
import unittest
from unittest.mock import patch

from piton import PitonAPIError, PitonClient


class ClientPrivacyTest(unittest.TestCase):
    def test_key_is_redacted_in_debug_output_and_logs(self):
        secret = "private-marker"
        client = PitonClient(api_key=f" {secret} ")
        with self.assertLogs("piton.sdk", level="INFO") as logs:
            logging.getLogger("piton.sdk").info("%s %r %s", client, client.api_key, vars(client))
        for output in (
            str(client),
            repr(client),
            str(vars(client)),
            repr(client.__dict__),
            json.dumps(vars(client), default=str),
            *logs.output,
        ):
            self.assertNotIn(secret, output)
        self.assertEqual(f"{client.api_key}", "[REDACTED]")
        self.assertEqual(repr(client.api_key), "[REDACTED]")
        self.assertIn("[REDACTED]", repr(vars(client)))
        self.assertEqual(
            client._request_headers(has_body=True)["Authorization"], f"Bearer {secret}"
        )

    def test_replacing_and_clearing_key(self):
        client = PitonClient()
        self.assertFalse(client.api_key)
        client.api_key = "replacement-marker"
        self.assertNotIn("replacement-marker", repr(vars(client)))
        self.assertEqual(
            client._request_headers(has_body=False)["Authorization"], "Bearer replacement-marker"
        )
        client.api_key = "  "
        self.assertNotIn("Authorization", client._request_headers(has_body=True))


class WorkerLoggingTest(unittest.TestCase):
    def test_failure_logs_only_safe_diagnostics(self):
        client = PitonClient(api_key="private-key")
        cases = [
            (PitonAPIError("POST", "/", 502, "private-body"), ["status=502"]),
            (
                PitonAPIError(
                    "POST",
                    "/",
                    200,
                    '{"code":10003,"request_id":"req_ABC123","message":"private-message",'
                    '"data":{"errors":[{"field":"private-field","message":"private-detail"}]}}',
                ),
                ["status=200", "code=10003", "request_id=req_ABC123"],
            ),
            (
                PitonAPIError(
                    "POST", "/", 200, '{"code":15001,"request_id":"req_bad\\nprivate-id"}'
                ),
                ["code=15001"],
            ),
            (OSError("private-transport"), ["report_failed"]),
        ]
        for exc, expected in cases:
            with self.subTest(error_type=type(exc).__name__):
                with (
                    self.assertLogs("piton.sdk") as logs,
                    patch.object(client, "_request_json", side_effect=exc),
                ):
                    client._report({"workflow_id": "private-run", "action": "fail"})
                record = logs.records[0]
                self.assertNotIn("private-", repr(vars(record)))
                for token in expected:
                    self.assertIn(token, record.getMessage())
        self.assertIn("private-body", cases[0][0].body)

    def test_startup_omits_endpoint_and_workflow_names(self):
        client = PitonClient()
        client._workflows["private-type"] = {}
        stop = threading.Event()
        stop.set()
        with self.assertLogs("piton.sdk", level="INFO") as logs:
            client.run_worker(concurrency=1, stop_event=stop)
        self.assertNotIn("private-", repr(vars(logs.records[0])))
