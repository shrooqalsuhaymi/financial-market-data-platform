import os
from datetime import datetime, timezone
from extract import extract_all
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


product = "BTC-USD"
bucket = os.environ["S3_BUCKET"]
limit = 1000
page = 1
cursor = None
max_pages = 3


def main():

    items, last_cursor, all_cursor = extract_all(
        API_URL, page, limit, cursor, max_pages
    )

    ingested_at = datetime.now(timezone.utc)

    if not items:
        print("No trades extracted")
        return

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

    print("Extracted trades:", len(items))
    print("Storage key:", key)
    print("HTTP Status:", save_items["ResponseMetadata"]["HTTPStatusCode"])
    print("Retrieved trades:", len(read_items))
    print("Data matches:", items == read_items)
    print("Metadata matches:", ingested_at == retrieved_time)
    print("Batch ID:", batch_id)
    print("Staged trades:", staged_count)
    
    sync_product(product)

    stats = process_batch(batch_id)

    print("Silver processing:")

    for key, value in stats.items():
        print(f"{key}: {value}")


if __name__ == "__main__":
    main()