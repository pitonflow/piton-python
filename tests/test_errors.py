from __future__ import annotations

import unittest

from piton import ErrorCode, PitonAPIError, RunNotFoundError
from piton.errors import parse_response


class ParseResponseTest(unittest.TestCase):
    def test_success_returns_the_data(self) -> None:
        body = '{"code":0,"message":"ok","ttl":1,"data":{"id":"w"}}'
        self.assertEqual(parse_response("GET", "/x", 200, body), {"id": "w"})

    def test_error_has_the_code(self) -> None:
        body = (
            '{"code":10003,"message":"validation failed","ttl":1,'
            '"data":{"errors":[{"field":"body.type","message":"required"}]}}'
        )
        with self.assertRaises(PitonAPIError) as caught:
            parse_response("POST", "/x", 200, body)
        self.assertEqual(caught.exception.code, ErrorCode.VALIDATION_FAILED)
        self.assertEqual(caught.exception.status, 200)
        self.assertIn("body.type: required", caught.exception.message)
        self.assertEqual(str(caught.exception), "piton api HTTP 200 code 10003")
        self.assertNotIn("required", repr(caught.exception))

    def test_typed_error_and_unknown_code(self) -> None:
        body = '{"code":15001,"reason":"run.not_found","request_id":"req_abc","data":{"id":"w"}}'
        with self.assertRaises(RunNotFoundError) as caught:
            parse_response("GET", "/x", 200, body)
        self.assertIsInstance(caught.exception, PitonAPIError)
        self.assertEqual(caught.exception.code, ErrorCode.RUN_NOT_FOUND)
        self.assertEqual(caught.exception.reason, "run.not_found")
        self.assertEqual(caught.exception.request_id, "req_abc")
        self.assertEqual(str(caught.exception), "piton api HTTP 200 code 15001 request_id req_abc")
        self.assertEqual(caught.exception.data, {"id": "w"})
        with self.assertRaises(PitonAPIError) as unknown:
            parse_response("GET", "/x", 200, '{"code":99999,"reason":"future.unknown"}')
        self.assertEqual(unknown.exception.reason, "future.unknown")

    def test_answer_from_something_else(self) -> None:
        for status in (200, 502):
            with self.assertRaises(PitonAPIError) as caught:
                parse_response("GET", "/x", status, "<html>hello</html>")
            self.assertEqual(caught.exception.code, 0)
            self.assertEqual(caught.exception.body, "<html>hello</html>")
            self.assertEqual(str(caught.exception), f"piton api HTTP {status}")

    def test_untrusted_request_id(self) -> None:
        body = '{"code":10003,"request_id":"req_bad private"}'
        with self.assertRaises(PitonAPIError) as caught:
            parse_response("POST", "/private", 200, body)
        self.assertEqual(str(caught.exception), "piton api HTTP 200 code 10003")


if __name__ == "__main__":
    unittest.main()
