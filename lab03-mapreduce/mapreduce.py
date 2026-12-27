import csv
import io
from collections import Counter
from itertools import batched, combinations

from storage import BUCKET, KEY


def matches(title):
    title = title.lower()
    return "php" in title and any(word in title for word in ("разработчик", "программист", "developer"))


def projected(stream):
    reader = csv.reader(stream)
    header = next(reader)
    i, n, k = (header.index(c) for c in ("id", "name", "key_skills"))
    for row in reader:
        yield row[i], row[n], row[k]


def mapper(rows, optimized, fail=False):
    counts = Counter()
    for name, raw in rows:
        if not matches(name):
            continue
        skills = sorted({s.strip().lower() for s in raw.split(",") if s.strip()})
        for size in (1, 2, 3):
            items = combinations(skills, size)
            if optimized:
                counts.update(items)
            else:
                for key in items:
                    counts[key] += 1
        if fail:
            raise RuntimeError("simulated mapper failure")
    return counts


def run(s3, optimized=False, simulate=False):
    result = Counter()
    seen = set()
    body = s3.get_object(Bucket=BUCKET, Key=KEY)["Body"]
    with io.TextIOWrapper(io.BufferedReader(body, 65536), encoding="utf-8-sig", newline="") as stream:
        records = projected(stream) if optimized else csv.DictReader(stream)
        for i, batch in enumerate(batched(records, 500), 1):
            rows = []
            for row in batch:
                key, title, raw = row if optimized else (row["id"], row["name"], row["key_skills"])
                if key not in seen:
                    seen.add(key)
                    rows.append((title, raw))
            try:
                partial = mapper(rows, optimized, simulate)
            except RuntimeError as error:
                if not simulate:
                    raise
                print(f"chunk {i}: {error}, retry")
                simulate = False
                partial = mapper(rows, optimized)
            result.update(partial)
    if simulate:
        raise ValueError("No matching rows")
    print(f"chunks={i}, unique vacancies={len(seen)}")
    return result
