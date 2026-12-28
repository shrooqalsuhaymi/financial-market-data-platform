import os
import argparse
import logging
import time

from datetime import datetime, timezone

from extract import extract_all, extract_next_window
from storage import (
    s3,
    generate_key,
    save_raw_data,
    read_raw_data,
    read_ingested_at
)
from loader import load_to_staging
from url import API_URL
from products import sync_product
from transform import process_batch
from state import get_watermark, advance_watermark

from pipeline_logging import (
    configure_logging,
    run_context,
    log_event
)


logger = logging.getLogger("market_pipeline.main")

source = "coinbase"
product = "BTC-USD"
bucket = os.environ["S3_BUCKET"]
limit = 1000
batch_size = 3000


def process_items(items, ingested_at):

    started = time.perf_counter()

    key = generate_key(product)

    save_items = save_raw_data(
        s3, bucket, key, items, ingested_at
    )

    read_items = read_raw_data(s3, bucket, key)
    retrieved_time = read_ingested_at(s3, bucket, key)

    if items != read_items:
        raise ValueError("Data does not match")

    if ingested_at != retrieved_time:
        raise ValueError("Metadata does not match")

    log_event(
        logger,
        "raw_data_verified",
        storage_key=key,
        http_status=save_items["ResponseMetadata"]["HTTPStatusCode"],
        retrieved_records=len(read_items),
        data_matches=True,
        metadata_matches=True
    )

    batch_id, staged_count = load_to_staging(
        read_items, bucket, key, product, retrieved_time
    )

    if staged_count != len(items):
        raise RuntimeError("Staging count mismatch")

    log_event(
        logger,
        "staging_completed",
        batch_id=str(batch_id),
        staged_records=staged_count
    )

    stats = process_batch(batch_id)

    log_event(
        logger,
        "silver_processing_completed",
        batch_id=str(batch_id),
        duration_seconds=round(
            time.perf_counter() - started, 3
        ),
        **stats
    )

    return stats


def iter_batches_oldest_first(items, size):

    if size <= 0:
        raise ValueError("Invalid batch size")

    for end in range(len(items), 0, -size):

        start = max(0, end - size)

        yield items[start:end]


def run_batch():

    items, last_cursor, all_cursor = extract_all(
        API_URL, 1, limit, None, 3
    )

    ingested_at = datetime.now(timezone.utc)

    log_event(
        logger,
        "batch_extraction_completed",
        extracted_records=len(items)
    )

    if not items:

        log_event(logger, "no_trades_extracted")

        return

    sync_product(product)

    process_items(items, ingested_at)


def run_incremental(max_pages=100):

    watermark = get_watermark(source, product)

    log_event(
        logger,
        "watermark_read",
        watermark=watermark
    )

    items, proposed_watermark, pages = extract_next_window(
        API_URL, limit, watermark, max_pages
    )

    ingested_at = datetime.now(timezone.utc)

    log_event(
        logger,
        "incremental_extraction_completed",
        extracted_records=len(items),
        pages_fetched=pages,
        proposed_watermark=proposed_watermark
    )

    if not items:

        log_event(
            logger,
            "no_new_trades",
            watermark=watermark
        )

        return

    sync_product(product)

    current_watermark = watermark

    total_inserted = 0
    total_duplicates = 0
    processed_batches = 0

    for batch_number, batch in enumerate(
        iter_batches_oldest_first(items, batch_size),
        start=1
    ):

        log_event(
            logger,
            "batch_started",
            batch_number=batch_number,
            records=len(batch)
        )

        stats = process_items(batch, ingested_at)

        if stats["total_records"] != len(batch):
            raise RuntimeError("Batch count mismatch")

        if stats["invalid_records"] or stats["conflict_records"]:
            raise RuntimeError(
                "Batch contains invalid or conflicting records"
            )

        if stats["new_records"] + stats["duplicate_records"] != len(batch):
            raise RuntimeError("Record reconciliation failed")

        if stats["inserted_records"] != stats["new_records"]:
            raise RuntimeError("Insertion count mismatch")

        previous_watermark = current_watermark

        current_watermark = advance_watermark(
            source,
            product,
            current_watermark,
            batch[0]["trade_id"]
        )

        total_inserted += stats["inserted_records"]
        total_duplicates += stats["duplicate_records"]
        processed_batches += 1

        log_event(
            logger,
            "watermark_advanced",
            batch_number=batch_number,
            previous_watermark=previous_watermark,
            current_watermark=current_watermark
        )

    if current_watermark != proposed_watermark:
        raise RuntimeError("Final watermark mismatch")

    log_event(
        logger,
        "incremental_processing_completed",
        processed_batches=processed_batches,
        inserted_records=total_inserted,
        duplicate_records=total_duplicates,
        initial_watermark=watermark,
        final_watermark=current_watermark
    )


def run_logged(mode, action, *args):

    configure_logging()

    with run_context(mode, source, product):

        started = time.perf_counter()

        log_event(logger, "run_started")

        try:

            result = action(*args)

        except Exception as exc:

            log_event(
                logger,
                "run_failed",
                level=logging.ERROR,
                error_type=type(exc).__name__,
                duration_seconds=round(
                    time.perf_counter() - started, 3
                )
            )

            raise

        log_event(
            logger,
            "run_succeeded",
            duration_seconds=round(
                time.perf_counter() - started, 3
            )
        )

        return result


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--mode",
        choices=["batch", "incremental"],
        default="batch"
    )

    args = parser.parse_args()

    if args.mode == "incremental":

        run_logged("incremental", run_incremental)

    else:

        run_logged("batch", run_batch)