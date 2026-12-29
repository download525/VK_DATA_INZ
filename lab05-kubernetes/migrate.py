import csv
import io
import json
import subprocess
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config

sys.path.insert(0, "../lab03-mapreduce")
from storage import BUCKET, KEY, connect


def plan(data, etag):
    stream = io.BytesIO(data)
    rows = csv.reader(line.decode("utf-8") for line in stream)
    header = next(rows)
    column = header.index("id")
    start = stream.tell()
    offsets = []
    for row in rows:
        offsets.append((row[column], stream.tell()))
    parts = []
    seen = set()
    for i in range(4):
        chunk = offsets[len(offsets)*i//4:len(offsets)*(i+1)//4]
        ids = {key for key, _ in chunk}
        end = chunk[-1][1]
        parts.append([start, end-1, sorted(ids & seen)])
        print(f"index={i} bytes={start}-{end-1} rows={len(chunk)}")
        seen.update(ids)
        start = end
    assert start == len(data)
    return dict(header=header, parts=parts, etag=etag)


def migrate():
    src = connect()
    env = dict(s.split("=", 1) for s in Path("work/s3.env").read_text().splitlines())
    dst = boto3.client("s3", endpoint_url="http://127.0.0.1:19005", region_name="us-east-1",
                       aws_access_key_id=env["RUSTFS_ACCESS_KEY"],
                       aws_secret_access_key=env["RUSTFS_SECRET_KEY"],
                       config=Config(s3={"addressing_style": "path"}))
    buckets = {b["Name"] for b in dst.list_buckets()["Buckets"]}
    for bucket, keys in [("vacancies", ["jobs.csv", "job1.json", "job2.json"]),
                         (BUCKET, ["results/PHP/skills2.json", KEY])]:
        if bucket not in buckets:
            dst.create_bucket(Bucket=bucket)
        for key in keys:
            data = src.get_object(Bucket=bucket, Key=key)["Body"].read()
            obj = dst.put_object(Bucket=bucket, Key=key, Body=data)
            assert dst.get_object(Bucket=bucket, Key=key)["Body"].read() == data
            print(f"s3://{bucket}/{key} bytes={len(data)} identical=True")
            if key == KEY:
                payload = json.dumps(plan(data, obj["ETag"])).encode()
                dst.put_object(Bucket=bucket, Key="plan.json", Body=payload)


if __name__ == "__main__":
    proc = subprocess.Popen(["kubectl", "-n", "dz5", "port-forward", "svc/rustfs", "19005:9000"],
                            stdout=subprocess.DEVNULL)
    try:
        time.sleep(2)
        assert proc.poll() is None
        migrate()
    finally:
        proc.terminate()
        proc.wait()
