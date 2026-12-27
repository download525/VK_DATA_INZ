import io
import json
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from statistics import median

import psutil

WORK = Path("work")


def sql_counts(s3, duckdb):
    from storage import BUCKET, KEY

    with duckdb.connect() as db:
        with s3.get_object(Bucket=BUCKET, Key=KEY)["Body"] as stream:
            data = io.BytesIO(stream.read())
        db.read_csv(data, all_varchar=True, header=True).create("jobs")
        query = Path("counts.sql").read_text(encoding="utf-8")
        rows = db.execute(query).fetchall()
        return Counter({tuple(k): n for k, n in rows})


def worker(mode):
    from storage import connect
    from mapreduce import run

    s3 = connect()
    if mode == "sql":
        import duckdb
    start = time.perf_counter()
    if mode == "sql":
        result = sql_counts(s3, duckdb)
    else:
        result = run(s3, optimized=mode == "fast", simulate=mode == "retry")
    elapsed = time.perf_counter() - start
    peak = psutil.Process().memory_info().peak_wset
    if not result:
        raise ValueError("No PHP skills found")
    with (WORK / "counts.jsonl").open("w", encoding="utf-8") as out:
        for key in sorted(result):
            print(json.dumps([key, result[key]], ensure_ascii=False), file=out)
    (WORK / "metrics.json").write_text(json.dumps([elapsed, peak]))


def profile():
    from storage import BUCKET, connect

    WORK.mkdir(exist_ok=True)
    s3 = connect()
    reference = None
    samples = {m: [] for m in ("mr", "fast", "sql", "retry")}
    for attempt in range(3):
        for mode, runs in samples.items():
            if mode == "retry" and attempt:
                continue
            cmd = [sys.executable, __file__, mode]
            subprocess.run(cmd, check=True)
            seconds, peak = json.loads((WORK / "metrics.json").read_text())
            runs.append([seconds, peak / 2**20])
            current = (WORK / "counts.jsonl").read_bytes()
            if reference is None:
                reference = current
            if current != reference:
                raise ValueError(f"Different counts: {mode}")
            print(f"{mode} #{attempt+1} {seconds:.3f} s {peak/2**20:.1f} MiB OK", flush=True)
    for mode, runs in samples.items():
        print(mode, "medians:", *(round(median(v), 3) for v in zip(*runs)))
    (WORK / "profile.json").write_text(json.dumps(samples))
    groups = {i: [] for i in (1, 2, 3)}
    for line in reference.splitlines():
        key, count = json.loads(line)
        groups[len(key)].append((key, count))
    for size, group in groups.items():
        group.sort(key=lambda pair: -pair[1])
        key = f"results/PHP/skills{size}.json"
        data = json.dumps(group, ensure_ascii=False).encode()
        s3.put_object(Bucket=BUCKET, Key=key, Body=data)
        assert s3.get_object(Bucket=BUCKET, Key=key)["Body"].read() == data
        print(key, len(group), sum(n for _, n in group), group[:1])


if __name__ == "__main__":
    if len(sys.argv) == 2:
        worker(*sys.argv[1:])
    else:
        profile()
