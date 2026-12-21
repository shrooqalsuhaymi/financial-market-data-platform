import os
from extract import extract_all
from storage import s3, generate_key, save_raw_data, read_raw_data
from url import API_URL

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

    if not items:
        print("No trades extracted")
        return

    key = generate_key(product)

    save_items = save_raw_data(s3, bucket, key, items)

    read_items = read_raw_data(s3, bucket, key)
    if items != read_items:
        raise ValueError("Data does not match")


    print("Extracted trades:", len(items))
    print("Storage key:", key)
    print("HTTP Status:", save_items["ResponseMetadata"]["HTTPStatusCode"])
    print("Retrieved trades:", len(read_items))
    print("Data matches:", items == read_items)



if __name__ == "__main__":
    main()