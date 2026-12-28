import json
import unittest
import requests

from datetime import datetime, timezone
from unittest.mock import patch, call

import extract as extractor


URL = "https://example.invalid/trades"


def make_response(status=200, headers=None, data=None):

    response = requests.Response()
    response.status_code = status
    response.url = URL
    response.encoding = "utf-8"

    response.headers.update(headers or {})

    response._content = json.dumps(
        data if data is not None else [{"trade_id": 101}]
    ).encode("utf-8")

    return response


class TestExtractRetry(unittest.TestCase):

    def setUp(self):

        request_patch = patch("extract.requests.get")
        sleep_patch = patch("extract.time.sleep")
        jitter_patch = patch(
            "extract.random.uniform",
            return_value=0.25
        )

        self.get = request_patch.start()
        self.sleep = sleep_patch.start()

        jitter_patch.start()

        self.addCleanup(request_patch.stop)
        self.addCleanup(sleep_patch.stop)
        self.addCleanup(jitter_patch.stop)

    def test_success_without_retry(self):

        self.get.return_value = make_response(
            headers={"cb-after": "101"}
        )

        items, cursor = extractor.extract(
            URL, 1000, None
        )

        self.assertEqual(items, [{"trade_id": 101}])
        self.assertEqual(cursor, "101")
        self.assertEqual(self.get.call_count, 1)

        self.sleep.assert_not_called()

    def test_timeout_recovery(self):

        self.get.side_effect = [
            requests.exceptions.Timeout(),
            make_response()
        ]

        extractor.extract(URL, 1000, None)

        self.assertEqual(self.get.call_count, 2)
        self.sleep.assert_called_once_with(2.25)

    def test_connection_recovery(self):

        self.get.side_effect = [
            requests.exceptions.ConnectionError(),
            make_response()
        ]

        extractor.extract(URL, 1000, None)

        self.assertEqual(self.get.call_count, 2)
        self.sleep.assert_called_once_with(2.25)

    def test_exponential_backoff(self):

        self.get.side_effect = [
            make_response(503),
            make_response(502),
            make_response()
        ]

        extractor.extract(URL, 1000, None)

        self.assertEqual(self.get.call_count, 3)

        self.assertEqual(
            self.sleep.call_args_list,
            [call(2.25), call(4.25)]
        )

    def test_retryable_http_errors(self):

        for status in [429, 500, 502, 503, 504]:

            with self.subTest(status=status):

                self.get.reset_mock()
                self.sleep.reset_mock()

                self.get.side_effect = [
                    make_response(status),
                    make_response()
                ]

                extractor.extract(URL, 1000, None)

                self.assertEqual(self.get.call_count, 2)
                self.sleep.assert_called_once_with(2.25)

    def test_retry_after_seconds(self):

        self.get.side_effect = [
            make_response(
                429,
                headers={"Retry-After": "10"}
            ),
            make_response()
        ]

        extractor.extract(URL, 1000, None)

        self.sleep.assert_called_once_with(10)

        self.assertEqual(self.get.call_count, 2)

    def test_retry_after_http_date(self):

        with patch(
            "extract.datetime",
            wraps=datetime
        ) as mock_datetime:

            mock_datetime.now.return_value = datetime(
                2026, 12, 27, 12, 0, 0,
                tzinfo=timezone.utc
            )

            delay = extractor.parse_retry_after(
                "Sun, 27 Dec 2026 12:00:15 GMT"
            )

        self.assertEqual(delay, 15)

    def test_invalid_retry_after(self):

        self.get.side_effect = [
            make_response(
                429,
                headers={"Retry-After": "invalid"}
            ),
            make_response()
        ]

        extractor.extract(URL, 1000, None)

        self.sleep.assert_called_once_with(2.25)

    def test_retry_delay_exceeds_limit(self):

        self.get.return_value = make_response(
            429,
            headers={"Retry-After": "120"}
        )

        with self.assertRaises(
            requests.exceptions.HTTPError
        ):
            extractor.extract(URL, 1000, None)

        self.assertEqual(self.get.call_count, 1)
        self.sleep.assert_not_called()

    def test_non_retryable_http_errors(self):

        for status in [400, 401, 403, 404, 501]:

            with self.subTest(status=status):

                self.get.reset_mock()
                self.sleep.reset_mock()

                self.get.return_value = make_response(status)

                with self.assertRaises(
                    requests.exceptions.HTTPError
                ):
                    extractor.extract(URL, 1000, None)

                self.assertEqual(self.get.call_count, 1)
                self.sleep.assert_not_called()

    def test_ssl_error_not_retried(self):

        self.get.side_effect = (
            requests.exceptions.SSLError()
        )

        with self.assertRaises(
            requests.exceptions.SSLError
        ):
            extractor.extract(URL, 1000, None)

        self.assertEqual(self.get.call_count, 1)
        self.sleep.assert_not_called()

    def test_retry_exhaustion(self):

        self.get.side_effect = (
            requests.exceptions.Timeout()
        )

        with self.assertRaises(
            requests.exceptions.Timeout
        ):
            extractor.extract(URL, 1000, None)

        self.assertEqual(self.get.call_count, 3)

        self.assertEqual(
            self.sleep.call_args_list,
            [call(2.25), call(4.25)]
        )

    def test_cursor_preserved_during_retry(self):

        self.get.side_effect = [
            make_response(503),
            make_response(
                headers={"cb-after": "100"}
            )
        ]

        _, cursor = extractor.extract(
            URL, 1000, "200"
        )

        expected_call = call(
            URL,
            params={
                "after": "200",
                "limit": 1000
            },
            timeout=10
        )

        self.assertEqual(
            self.get.call_args_list,
            [expected_call, expected_call]
        )

        self.assertEqual(cursor, "100")

    def test_invalid_json_not_retried(self):

        response = make_response()
        response._content = b"invalid json"

        self.get.return_value = response

        with self.assertRaises(
            requests.exceptions.JSONDecodeError
        ):
            extractor.extract(URL, 1000, None)

        self.assertEqual(self.get.call_count, 1)
        self.sleep.assert_not_called()


if __name__ == "__main__":
    unittest.main()