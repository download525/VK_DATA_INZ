import io
import sys
from collections import Counter
from itertools import combinations
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab03-mapreduce"))
from mapreduce import matches, projected
from storage import BUCKET, KEY


REFERENCE = "results/PHP/skills2.json"


def records(s3):
    body = s3.get_object(Bucket=BUCKET, Key=KEY)["Body"]
    seen = set()
    rows = []
    with io.TextIOWrapper(io.BufferedReader(body), encoding="utf-8-sig", newline="") as stream:
        for key, name, skills in projected(stream):
            if key not in seen and matches(name):
                rows.append(skills)
            seen.add(key)
    return rows


def unpack(data):
    return Counter({tuple(pair): n for pair, n in data})


def count_pairs(block):
    counts = Counter()
    for raw in block:
        skills = sorted({s.strip().lower() for s in raw.split(",") if s.strip()})
        counts.update(combinations(skills, 2))
    return counts
