import os
import sys
from pathlib import Path

import boto3
from botocore.config import Config

BUCKET = "hh-lake"
KEY = "raw/jobs.csv"
ENDPOINT = "127.0.0.1:19000"


def connect():
    return boto3.client(
        "s3", endpoint_url=f"http://{ENDPOINT}", region_name="us-east-1",
        aws_access_key_id=os.environ["RUSTFS_ACCESS_KEY"],
        aws_secret_access_key=os.environ["RUSTFS_SECRET_KEY"],
        config=Config(s3={"addressing_style": "path"}),
    )


if __name__ == "__main__":
    s3 = connect()
    if BUCKET not in {b["Name"] for b in s3.list_buckets()["Buckets"]}:
        s3.create_bucket(Bucket=BUCKET)
    path = Path(sys.argv[1])
    with path.open("rb") as f:
        s3.put_object(Bucket=BUCKET, Key=KEY, Body=f)
    print(f"s3://{BUCKET}/{KEY}", s3.head_object(Bucket=BUCKET, Key=KEY)["ContentLength"], "bytes")
