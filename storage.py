import os
import boto3
import json
from dotenv import load_dotenv
from datetime import datetime, timezone

load_dotenv()

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["S3_ENDPOINT"],
    aws_access_key_id=os.environ["S3_ACCESS_KEY"],
    aws_secret_access_key=os.environ["S3_SECRET_KEY"],
    region_name="us-east-1"
)


def save_raw_data(s3, bucket, key, data, ingested_at=None):
    body = json.dumps(data).encode("utf-8")

    metadata = {}

    if ingested_at is not None:
        metadata["ingested-at"] = ingested_at.isoformat()

    return s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=body,
        ContentType="application/json",
        Metadata=metadata
    )


def read_ingested_at(s3, bucket, key):
    response = s3.head_object(
        Bucket=bucket,
        Key=key
    )

    value = response.get("Metadata", {}).get("ingested-at")

    return datetime.fromisoformat(value) if value else None


def read_raw_data(s3, bucket, key):
    response = s3.get_object(
        Bucket=bucket,
        Key=key
    )

    data = json.loads(response["Body"].read())

    return data


def generate_key(product):
    now = datetime.now(timezone.utc)

    year = now.strftime("%Y")
    month = now.strftime("%m")
    day = now.strftime("%d")
    timestamp = now.strftime("%H%M%S%f")

    path = f"{product}/year={year}/month={month}/day={day}/trades_{timestamp}.json"

    return path


if __name__ == "__main__":

    test_data = [
        {"trade_id": 1, "price": "95000.50"},
        {"trade_id": 2, "price": "95001.20"}
    ]

    bucket = os.environ["S3_BUCKET"]
    key = "test/sample.json"

    ingested_at = datetime.now(timezone.utc)

    result = save_raw_data(
        s3, bucket, key, test_data, ingested_at
    )

    retrieved_data = read_raw_data(s3, bucket, key)
    retrieved_time = read_ingested_at(s3, bucket, key)

    print("HTTP Status:", result["ResponseMetadata"]["HTTPStatusCode"])
    print("Retrieved data:", retrieved_data)
    print("Data matches:", test_data == retrieved_data)
    print("Metadata matches:", ingested_at == retrieved_time)

    print(generate_key("BTC-USD"))
    print(generate_key("ETH-USD"))