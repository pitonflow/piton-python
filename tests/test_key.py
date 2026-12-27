import unittest
from unittest.mock import patch

from piton import PitonClient


class WorkflowKeyTest(unittest.TestCase):
    def test_limit_before_http(self):
        client = PitonClient(api_key="fake")
        key = "a0" * 128
        with patch.object(client, "_request_json", return_value={"run_id": "ok"}) as send:
            client.start_workflow("order", key)
            with self.assertRaisesRegex(ValueError, "256"):
                client.start_workflow("order", " " + key)
            send.assert_called_once()
