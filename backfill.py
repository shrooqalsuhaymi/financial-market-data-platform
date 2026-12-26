import argparse
from datetime import datetime, timezone

from extract import extract_trade_range
from main import (
    source,
    product,
    limit,
    batch_size,
    process_items,
    iter_batches_oldest_first
)
from products import sync_product
from state import get_watermark
from url import API_URL


def run_backfill(start_id, end_id):
    watermark = get_watermark(source, product)

    if end_id >= watermark:
        raise ValueError("Backfill range must be historical")

    items, pages = extract_trade_range(
        API_URL, start_id, end_id, limit
    )

    ingested_at = datetime.now(timezone.utc)

    print("Historical trades:", len(items))
    print("Pages fetched:", pages)

    sync_product(product)

    total_inserted = 0
    total_duplicates = 0

    for number, batch in enumerate(
        iter_batches_oldest_first(items, batch_size), start=1
    ):
        print(f"\nProcessing backfill batch {number}")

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

    print("\nBackfill completed")
    print("Inserted trades:", total_inserted)
    print("Duplicate trades:", total_duplicates)
    print("Watermark before:", watermark)
    print("Watermark after:", get_watermark(source, product))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("start_id", type=int)
    parser.add_argument("end_id", type=int)

    args = parser.parse_args()

    run_backfill(args.start_id, args.end_id)