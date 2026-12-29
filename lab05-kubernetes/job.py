import csv
import io
import json
import os
import sys
from collections import Counter
from pathlib import Path
from time import perf_counter

import boto3
from botocore.config import Config

from pairs import count_pairs, matches, unpack

BUCKET = "hh-lake"
KEY = "raw/jobs.csv"


def client():
    return boto3.client(
        "s3", endpoint_url="http://rustfs:9000", region_name="us-east-1",
        aws_access_key_id=os.environ["RUSTFS_ACCESS_KEY"],
        aws_secret_access_key=os.environ["RUSTFS_SECRET_KEY"],
        config=Config(s3={"addressing_style": "path"}),
    )


def read(s3, key):
    return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())


def count(stream, header=None, skip=()):
    rows = csv.DictReader(stream, fieldnames=header)
    seen = set(skip)
    skills = []
    total = 0
    for total, row in enumerate(rows, 1):
        key = row["id"]
        if key not in seen and matches(row["name"]):
            skills.append(row["key_skills"])
        seen.add(key)
    print(f"rows={total} php={len(skills)}")
    return count_pairs(skills)


def part(s3):
    i = int(os.environ["JOB_COMPLETION_INDEX"])
    plan = read(s3, "plan.json")
    start, end, skip = plan["parts"][i]
    interval = f"bytes={start}-{end}"
    print(f"index={i} range={interval}")
    response = s3.get_object(Bucket=BUCKET, Key=KEY, Range=interval, IfMatch=plan["etag"])
    assert response["ContentLength"] == end - start + 1
    with io.TextIOWrapper(io.BufferedReader(response["Body"]), encoding="utf-8", newline="") as stream:
        counts = count(stream, plan["header"], skip)
    result = json.dumps([plan["etag"], sorted(counts.items())], ensure_ascii=False)
    s3.put_object(Bucket=BUCKET, Key=f"parts/{i}.json", Body=result.encode())
    print(f"pairs={len(counts)} total={sum(counts.values())}")


def reduce_parts(s3):
    plan = read(s3, "plan.json")
    result = Counter()
    for i in range(len(plan["parts"])):
        etag, items = read(s3, f"parts/{i}.json")
        assert etag == plan["etag"]
        result.update(unpack(items))
    return result


def verify(result):
    expected = json.loads(Path("skills2.json").read_bytes())
    ranked = sorted(result.items(), key=lambda item: (-item[1], item[0]))
    assert result == unpack(expected)
    assert json.loads(json.dumps(ranked[:10])) == expected[:10]
    print(f"pairs={len(result)} total={sum(result.values())} full_match=True top10_match=True")
    for pair, n in ranked[:10]:
        print(*pair, n, sep=",")


if __name__ == "__main__":
    start = perf_counter()
    mode = sys.argv[1]
    if mode == "single":
        with open("/input/jobs.csv", encoding="utf-8-sig", newline="") as stream:
            verify(count(stream))
    elif mode == "part":
        part(client())
    elif mode == "reduce":
        verify(reduce_parts(client()))
    else:
        raise ValueError(mode)
    peak = int(Path("/sys/fs/cgroup/memory.peak").read_text())
    print(f"seconds={perf_counter()-start:.3f} peak_bytes={peak} peak_MiB={peak/2**20:.2f}")
