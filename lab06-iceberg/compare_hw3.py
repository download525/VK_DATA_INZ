import csv
import json
import sys
from collections import defaultdict
from itertools import combinations
from pathlib import Path
from statistics import median

sys.path.insert(0, "../lab03-mapreduce")
from analysis import salary
from mapreduce import matches


def compare(path):
    groups = defaultdict(list)
    seen = set()
    with open(path, encoding="utf-8-sig", newline="") as src:
        for row in csv.DictReader(src):
            if row["id"] in seen:
                continue
            seen.add(row["id"])
            if not matches(row["name"]):
                continue
            skills = sorted({s.strip().lower() for s in row["key_skills"].split(",") if s.strip()})
            for size in (1, 2, 3):
                for key in combinations(skills, size):
                    groups[key].append(salary(row))
    with open("results/comparison.csv", "w", newline="", encoding="utf-8") as file:
        out = csv.writer(file)
        out.writerow(["size", "stack", "hw3_count", "gold_count", "hw3_rur_n",
                      "hw3_rur_median", "gold_net_n", "gold_net_median"])
        for size in (1, 2, 3):
            ref = json.loads(Path(f"../lab03-mapreduce/results/skills{size}.json").read_bytes())
            with open(f"results/top{size}.csv", encoding="utf-8") as src:
                for (key, count), gold in zip(ref[:10], csv.DictReader(src), strict=True):
                    values = groups[tuple(key)]
                    rub = [v for v in values if v is not None]
                    assert gold["stack"] == " + ".join(key)
                    assert len(values) == count == int(gold["gold_count"])
                    out.writerow([size, gold["stack"], count, gold["gold_count"], len(rub),
                                  median(rub) if rub else None, gold["paid"], gold["current_median"]])


if __name__ == "__main__":
    compare(sys.argv[1])
