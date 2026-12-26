import os
import argparse
from datetime import datetime, timezone

from extract import extract_all, extract_incremental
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


source = "coinbase"
product = "BTC-USD"
bucket = os.environ["S3_BUCKET"]
limit = 1000
batch_size = 3000


def process_items(items, ingested_at):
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

    batch_id, staged_count = load_to_staging(
        read_items, bucket, key, product, retrieved_time
    )

    if staged_count != len(items):
        raise RuntimeError("Staging count mismatch")

    print("Storage key:", key)
    print("HTTP Status:", save_items["ResponseMetadata"]["HTTPStatusCode"])
    print("Retrieved trades:", len(read_items))
    print("Data matches:", items == read_items)
    print("Metadata matches:", ingested_at == retrieved_time)
    print("Batch ID:", batch_id)
    print("Staged trades:", staged_count)

    stats = process_batch(batch_id)

    print("Silver processing:")

    for name, value in stats.items():
        print(f"{name}: {value}")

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

    if not items:
        print("No trades extracted")
        return

    print("Extracted trades:", len(items))

    sync_product(product)
    process_items(items, ingested_at)


def run_incremental(max_pages=100):
    watermark = get_watermark(source, product)

    print("Current watermark:", watermark)

    items, proposed_watermark, pages = extract_incremental(
        API_URL, limit, watermark, max_pages
    )

    ingested_at = datetime.now(timezone.utc)

    print("New trades:", len(items))
    print("Pages fetched:", pages)
    print("Proposed watermark:", proposed_watermark)

    if not items:
        print("No new trades")
        return

    sync_product(product)

    current_watermark = watermark

    for batch_number, batch in enumerate(
        iter_batches_oldest_first(items, batch_size), start=1
    ):
        print(f"\nProcessing batch {batch_number}")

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

        current_watermark = advance_watermark(
            source,
            product,
            current_watermark,
            batch[0]["trade_id"]
        )

        print("Updated watermark:", current_watermark)

    if current_watermark != proposed_watermark:
        raise RuntimeError("Final watermark mismatch")

    print("\nIncremental pipeline completed successfully")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--mode",
        choices=["batch", "incremental"],
        default="batch"
    )

    args = parser.parse_args()

    if args.mode == "incremental":
        run_incremental()
    else:
        run_batch()