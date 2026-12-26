import asyncio
import threading
import unittest
from unittest.mock import Mock

from piton import NonRetryableError, PitonClient, sleep


class AsyncWorkerTest(unittest.IsolatedAsyncioTestCase):
    def test_endpoints(self):
        self.assertEqual(PitonClient(api_key="key").base_url, "https://pitonflow.com")
        client = PitonClient("http://localhost:8080/proxy/api/v1/", api_key="key")
        self.assertEqual(client.base_url, "http://localhost:8080/proxy")

    async def test_activity_runs_on_callers_loop(self):
        loop = asyncio.get_running_loop()
        client = PitonClient("http://localhost")
        stop = threading.Event()
        task = dict(type="demo", step_name="step", run_id="run", claim_token="token", step_index=0)

        async def step(ctx):
            await asyncio.sleep(0)
            self.assertIs(asyncio.get_running_loop(), loop)
            if ctx.attempt == 1:
                return sleep(100, checkpoint={"page": 2})
            raise NonRetryableError("declined")

        client._workflows = {"demo": {"step": step}}
        client._report = Mock()

        def poll(*args):
            attempt = client._report.call_count + 1
            if attempt > 2:
                stop.set()
                return {}
            return {"task": dict(task, attempt=attempt)}

        client._poll_request = poll
        await asyncio.wait_for(client.run_worker_async(1, stop_event=stop), 3)
        first, second = [call.args[0] for call in client._report.call_args_list]
        self.assertEqual(first["outcome"], "sleep")
        self.assertEqual(first["checkpoint"], {"page": 2})
        self.assertTrue(second["non_retryable"])
        self.assertEqual(second["error"], "declined")

    async def test_cancellation_stops_inflight_activity_without_reporting(self):
        client = PitonClient("http://localhost")
        started = asyncio.Event()
        finished = asyncio.Event()

        async def step(ctx):
            try:
                started.set()
                await asyncio.Event().wait()
            finally:
                finished.set()

        client._workflows = {"demo": {"step": step}}
        client._report = Mock()
        client._poll_request = Mock(
            return_value={
                "task": dict(
                    type="demo", step_name="step", run_id="id", claim_token="t", step_index=0
                )
            }
        )
        worker = asyncio.create_task(client.run_worker_async(1))
        await asyncio.wait_for(started.wait(), 2)
        worker.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(worker, 2)
        self.assertTrue(finished.is_set())
        client._report.assert_not_called()
