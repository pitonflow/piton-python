import unittest
from unittest.mock import patch

from piton import NonRetryableError, PitonClient, Step, Workflow, sleep, wait_for_signal


class LimitsTest(unittest.TestCase):
    def test_local_limits(self):
        client = PitonClient(api_key="fake")
        long = "🐸" * 257
        with patch.object(client, "_request_json") as send:
            for call in (
                lambda: client.set_alias("order", "ok", long),
                lambda: client.set_alias("order", "canary?", "v2"),
                lambda: client.start_workflow(" order", "ok"),
                lambda: client.start_workflow("order", "a b "),
                lambda: client.start_workflow("order", "trip:\u202eabc"),
                lambda: client.start_workflow("bad<type>", "ok"),
                lambda: client.set_alias("order", "qa\u200b", "v1"),
                lambda: client.deliver_signal("id", "ok", "a\x00b"),
                lambda: wait_for_signal("approval", "a\U000e0100"),
                lambda: client.register_workflow(
                    Workflow("order", [Step("a", lambda _: None, description="bad\t")])
                ),
                lambda: client.start_workflow("order", "ok", version=long),
                lambda: client.deliver_signal("id", "ok", long),
                lambda: client.register_workflow(
                    Workflow("order", [Step("a", lambda _: None, max_retry=101)])
                ),
                lambda: PitonClient(lease_ms=300001),
                lambda: sleep(31536000001),
                lambda: wait_for_signal("approval", long),
            ):
                with self.subTest(call=call), self.assertRaises(ValueError):
                    call()
            send.assert_not_called()

    def test_invalid_directive_is_non_retryable(self):
        with self.assertRaises(NonRetryableError):
            wait_for_signal("🐸" * 129, "ok")
        self.assertEqual(wait_for_signal("🐸" * 128, "ok").wait_key, "ok")
