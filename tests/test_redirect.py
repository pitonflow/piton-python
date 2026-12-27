import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

from piton import PitonAPIError, PitonClient


class RedirectTest(unittest.TestCase):
    def test_reject_redirects(self):
        hits = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                self.rfile.read(int(self.headers.get("Content-Length", 0)))
                if self.path.startswith("/target"):
                    hits.append(self.command)
                    self.send_response(204)
                    self.end_headers()
                    return
                location = "/target" if self.command == "GET" else target + "/target"
                self.send_response(code)
                self.send_header("Location", location + "?private-marker")
                self.end_headers()
                self.wfile.write(b"private-marker")

            do_POST = do_GET

        def serve():
            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            self.addCleanup(server.server_close)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            self.addCleanup(thread.join)
            self.addCleanup(server.shutdown)
            return f"http://127.0.0.1:{server.server_port}"

        target = serve()
        override = patch("piton.client._API_ORIGIN", serve())
        override.start()
        self.addCleanup(override.stop)
        client = PitonClient(api_key="test-only")
        for code in (301, 302, 303, 307, 308):
            for operation in ("GET", "POST", "poll"):
                with self.subTest(code=code, operation=operation):
                    with self.assertRaises(PitonAPIError) as raised:
                        if operation == "poll":
                            client._poll_request({"worker_id": "test"}, threading.Event())
                        else:
                            body = {"input": "test"} if operation == "POST" else None
                            client._request_json(operation, "/api/v1/runs", body)
                    self.assertEqual(raised.exception.status, code)
                    self.assertNotIn("private-marker", str(raised.exception))
                    self.assertFalse(client._active_polls)
        self.assertEqual(hits, [])
