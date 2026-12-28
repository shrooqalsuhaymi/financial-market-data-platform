import logging
import random
import time
import requests

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from url import API_URL

from pipeline_logging import (
    configure_logging,
    log_event
)


logger = logging.getLogger("extract")

MAX_ATTEMPTS = 3
REQUEST_TIMEOUT = 10
BASE_RETRY_DELAY = 2
MAX_RETRY_DELAY = 30

RETRYABLE_STATUS_CODES = {
    429, 500, 502, 503, 504
}


cursor = None
limit = 1000
page = 1
max_pages = 3


def main(url, page, limit, cursor, max_pages):

    all_pages, cursor, all_cursor = extract_all(
        url, page, limit, cursor, max_pages
    )

    return all_pages, cursor, all_cursor


def parse_retry_after(value):

    if not value:
        return None

    value = value.strip()

    try:

        if value.isascii() and value.isdigit():
            return int(value)

        retry_time = parsedate_to_datetime(value)

        if retry_time.tzinfo is None:

            retry_time = retry_time.replace(
                tzinfo=timezone.utc
            )

        delay = (
            retry_time - datetime.now(timezone.utc)
        ).total_seconds()

        return max(0, delay)

    except (ValueError, TypeError, OverflowError):

        return None


def calculate_retry_delay(attempt, retry_after=None):

    delay = BASE_RETRY_DELAY * (2 ** (attempt - 1))

    delay += random.uniform(0, 0.5)

    if retry_after is not None:

        delay = max(delay, retry_after)

    return delay


def extract(url, limit, cursor):

    for attempt in range(1, MAX_ATTEMPTS + 1):

        try:

            response = requests.get(
                url,
                params={
                    "after": cursor,
                    "limit": limit
                },
                timeout=REQUEST_TIMEOUT
            )

            response.raise_for_status()

            result = response.json()
            next_cursor = response.headers.get("cb-after")

            return result, next_cursor

        except (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
            requests.exceptions.HTTPError
        ) as exc:

            retry_after = None
            status = None
            reason = type(exc).__name__

            if isinstance(exc, requests.exceptions.SSLError):

                log_event(
                    logger,
                    "rest_request_failed",
                    level=logging.ERROR,
                    reason=reason,
                    attempt=attempt,
                    failure_reason="non_retryable"
                )

                raise

            if isinstance(exc, requests.exceptions.HTTPError):

                error_response = exc.response

                if error_response is not None:

                    status = error_response.status_code

                if status not in RETRYABLE_STATUS_CODES:

                    log_event(
                        logger,
                        "rest_request_failed",
                        level=logging.ERROR,
                        reason=reason,
                        http_status=status,
                        attempt=attempt,
                        failure_reason="non_retryable"
                    )

                    raise

                reason = f"HTTP {status}"

                retry_after = parse_retry_after(
                    error_response.headers.get("Retry-After")
                )

            if attempt == MAX_ATTEMPTS:

                log_event(
                    logger,
                    "rest_request_failed",
                    level=logging.ERROR,
                    reason=reason,
                    http_status=status,
                    attempts=attempt,
                    failure_reason="retry_exhausted"
                )

                raise

            delay = calculate_retry_delay(
                attempt, retry_after
            )

            if delay > MAX_RETRY_DELAY:

                log_event(
                    logger,
                    "rest_request_failed",
                    level=logging.ERROR,
                    reason=reason,
                    http_status=status,
                    attempt=attempt,
                    required_delay_seconds=round(delay, 2),
                    max_delay_seconds=MAX_RETRY_DELAY,
                    failure_reason="retry_delay_exceeded"
                )

                raise

            log_event(
                logger,
                "rest_retry_scheduled",
                level=logging.WARNING,
                reason=reason,
                http_status=status,
                attempt=attempt,
                max_attempts=MAX_ATTEMPTS,
                retry_after_seconds=retry_after,
                delay_seconds=round(delay, 2)
            )

            time.sleep(delay)


def extract_all(url, page, limit, cursor, max_pages):

    data_list = []
    all_cursor = []

    while True:

        result, cursor = extract(url, limit, cursor)

        data_list.extend(result)
        all_cursor.append(cursor)

        if page == max_pages or not result or not cursor:
            break

        page += 1

    return data_list, cursor, all_cursor


def extract_incremental(
    url, limit, watermark, max_pages=100
):

    if not 1 <= limit <= 1000:
        raise ValueError("Invalid page limit")

    if watermark <= 0 or max_pages <= 0:
        raise ValueError("Invalid extraction parameters")

    items = []
    seen_cursors = set()
    cursor = None
    previous_id = None

    for page_number in range(1, max_pages + 1):

        result, next_cursor = extract(
            url, limit, cursor
        )

        if not isinstance(result, list) or not result:
            raise RuntimeError("Watermark not reached")

        for item in result:

            trade_id = item.get("trade_id")

            if type(trade_id) is not int or trade_id <= 0:
                raise ValueError("Invalid trade ID")

            if previous_id is not None and trade_id >= previous_id:
                raise RuntimeError("Unexpected trade ordering")

            previous_id = trade_id

            if trade_id == watermark:

                new_watermark = (
                    items[0]["trade_id"] if items else watermark
                )

                return items, new_watermark, page_number

            if trade_id < watermark:
                raise RuntimeError("Saved watermark was skipped")

            items.append(item)

        if not next_cursor or next_cursor in seen_cursors:
            raise RuntimeError("Invalid or repeated cursor")

        seen_cursors.add(next_cursor)
        cursor = next_cursor

    raise RuntimeError("Page limit reached before watermark")


def extract_trade_range(
    url, start_id, end_id, limit=1000, max_pages=100
):

    if start_id <= 0 or end_id < start_id:
        raise ValueError("Invalid trade range")

    if not 1 <= limit <= 1000 or max_pages <= 0:
        raise ValueError("Invalid extraction parameters")

    items = []
    cursor = str(end_id + 1)
    seen_cursors = {cursor}
    expected_id = end_id

    for page_number in range(1, max_pages + 1):

        result, next_cursor = extract(
            url, limit, cursor
        )

        if not isinstance(result, list) or not result:
            raise RuntimeError("Historical range not completed")

        for item in result:

            trade_id = item.get("trade_id")

            if type(trade_id) is not int or trade_id != expected_id:

                raise RuntimeError(
                    f"Expected trade {expected_id}, "
                    f"received {trade_id}"
                )

            items.append(item)

            if trade_id == start_id:

                return items, page_number

            expected_id -= 1

        if not next_cursor or next_cursor in seen_cursors:
            raise RuntimeError("Invalid or repeated cursor")

        seen_cursors.add(next_cursor)
        cursor = next_cursor

    raise RuntimeError(
        "Page limit reached before completing range"
    )


def extract_next_window(
    url, limit, watermark, max_pages=100, max_trades=30000
):

    if not 1 <= limit <= 1000:
        raise ValueError("Invalid page limit")

    if watermark <= 0 or max_pages <= 0 or max_trades <= 0:
        raise ValueError("Invalid extraction parameters")

    window_size = min(
        max_trades, limit * max_pages - 1
    )

    if window_size <= 0:
        raise ValueError("Invalid window size")

    latest_items, _ = extract(url, 1, None)

    if not isinstance(latest_items, list) or len(latest_items) != 1:
        raise RuntimeError("Unable to determine latest trade")

    latest_id = latest_items[0].get("trade_id")

    if type(latest_id) is not int or latest_id <= 0:
        raise ValueError("Invalid latest trade ID")

    if latest_id < watermark:
        raise RuntimeError("Latest trade is behind watermark")

    backlog = latest_id - watermark

    log_event(
        logger,
        "rest_source_observed",
        latest_trade_id=latest_id,
        latest_trade_time=latest_items[0].get("time"),
        watermark=watermark,
        backlog_trade_ids=backlog
    )

    if backlog == 0:

        return [], watermark, 1

    if backlog > window_size:

        start_id = watermark + 1
        end_id = watermark + window_size

        log_event(
            logger,
            "extraction_window_selected",
            extraction_mode="bounded_catch_up",
            start_trade_id=start_id,
            end_trade_id=end_id,
            window_size=window_size
        )

        items, pages = extract_trade_range(
            url, start_id, end_id, limit, max_pages
        )

        return items, end_id, pages + 1

    log_event(
        logger,
        "extraction_window_selected",
        extraction_mode="incremental",
        window_size=window_size
    )

    items, proposed_watermark, pages = extract_incremental(
        url, limit, watermark, max_pages
    )

    if len(items) != proposed_watermark - watermark:
        raise RuntimeError("Missing trade IDs in incremental range")

    if len(items) > window_size:
        raise RuntimeError("Extraction window exceeded")

    return items, proposed_watermark, pages + 1


if __name__ == "__main__":

    configure_logging()

    ids = set()

    items, cursor, all_cursor = main(
        API_URL, page, limit, cursor, max_pages
    )

    for item in items:

        ids.add(item["trade_id"])

    print(f"Number of trades: {len(items)}")
    print(f"Number of unique trade IDs: {len(ids)}")
    print(f"Number of cursors received: {len(all_cursor)}")
    print(f"Last cursor: {cursor}")