import argparse
import logging

from datetime import datetime, timezone

from extract import extract_trade_range
from main import (
    source,
    product,
    limit,
    batch_size,
    process_items,
    iter_batches_oldest_first,
    run_logged
)

from products import sync_product
from state import get_watermark
from url import API_URL
from pipeline_logging import log_event


logger = logging.getLogger("market_pipeline.backfill")


def run_backfill(start_id, end_id):

    watermark = get_watermark(source, product)

    if end_id >= watermark:
        raise ValueError("Backfill range must be historical")

    log_event(
        logger,
        "backfill_range_selected",
        start_trade_id=start_id,
        end_trade_id=end_id,
        current_watermark=watermark
    )

    items, pages = extract_trade_range(
        API_URL, start_id, end_id, limit
    )

    ingested_at = datetime.now(timezone.utc)

    log_event(
        logger,
        "backfill_extraction_completed",
        extracted_records=len(items),
        pages_fetched=pages
    )

    sync_product(product)

    total_inserted = 0
    total_duplicates = 0
    processed_batches = 0

    for number, batch in enumerate(
        iter_batches_oldest_first(items, batch_size),
        start=1
    ):

        log_event(
            logger,
            "backfill_batch_started",
            batch_number=number,
            records=len(batch)
        )

        stats = process_items(batch, ingested_at)

        if stats["total_records"] != len(batch):
            raise RuntimeError("Batch count mismatch")

        if stats["invalid_records"] or stats["conflict_records"]:
            raise RuntimeError("Invalid or conflicting records")

        if stats["new_records"] + stats["duplicate_records"] != len(batch):
            raise RuntimeError("Record reconciliation failed")

        if stats["inserted_records"] != stats["new_records"]:
            raise RuntimeError("Insertion count mismatch")

        total_inserted += stats["inserted_records"]
        total_duplicates += stats["duplicate_records"]
        processed_batches += 1

    log_event(
        logger,
        "backfill_completed",
        processed_batches=processed_batches,
        inserted_records=total_inserted,
        duplicate_records=total_duplicates,
        watermark_before=watermark,
        watermark_after=get_watermark(source, product)
    )


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument("start_id", type=int)
    parser.add_argument("end_id", type=int)

    args = parser.parse_args()

    run_logged(
        "backfill",
        run_backfill,
        args.start_id,
        args.end_id
    )