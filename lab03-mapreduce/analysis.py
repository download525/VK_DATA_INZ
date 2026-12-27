import csv
import io
import json
from collections import Counter, defaultdict
from itertools import combinations
from pathlib import Path
from statistics import median

from mapreduce import matches
from storage import BUCKET, KEY, connect


def salary(row):
    if row["salary_currency"] != "RUR":
        return None
    bounds = [float(row[k] or 0) for k in ("salary_from", "salary_to")]
    positive = [b for b in bounds if b > 0]
    return median(positive) if positive else None


def analyze(minimum=5):
    salaries = defaultdict(list)
    totals = Counter()
    cities = defaultdict(list)
    seen = set()
    body = connect().get_object(Bucket=BUCKET, Key=KEY)["Body"]
    with io.TextIOWrapper(io.BufferedReader(body), encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            if row["id"] in seen:
                continue
            seen.add(row["id"])
            if not matches(row["name"]):
                continue
            pay = salary(row)
            skills = sorted({s.strip().lower() for s in row["key_skills"].split(",") if s.strip()})
            cities[row["city"]].append((pay, skills))
            for size in (1, 2, 3):
                for stack in combinations(skills, size):
                    totals[stack] += 1
                    if pay is not None:
                        salaries[stack].append(pay)

    regions = []
    for city, vacancies in sorted(cities.items(), key=lambda item: -len(item[1])):
        wages = [w for w, _ in vacancies if w is not None]
        if not city or not wages:
            continue
        top = []
        for size in (1, 2, 3):
            counts = Counter(k for _, skills in vacancies for k in combinations(skills, size))
            top.append(counts.most_common(3))
        regions.append(dict(city=city, jobs=len(vacancies), paid=len(wages),
                            median=median(wages), skilled=sum(bool(s) for _, s in vacancies), top=top))
        if len(regions) == 3:
            break

    effects = []
    for stack, values in salaries.items():
        if len(stack) < 2 or len(values) < minimum:
            continue
        base = max(combinations(stack, len(stack)-1), key=totals.get)
        before = median(salaries[base])
        after = median(values)
        effects.append(dict(stack=stack, base=base, base_n=len(salaries[base]),
                            n=len(values), before=before, after=after, delta=after-before))
    effects.sort(key=lambda e: e["delta"])
    wages = [w for group in cities.values() for w, _ in group if w is not None]
    return dict(skilled=sum(bool(s) for g in cities.values() for _, s in g), segment="PHP", jobs=sum(map(len, cities.values())), paid=len(wages),
                median=median(wages) if wages else None, regions=regions, effects=effects)


if __name__ == "__main__":
    result = analyze()
    Path("work").mkdir(exist_ok=True)
    Path("work/analysis.json").write_text(json.dumps(result, ensure_ascii=False, indent=2),
                                         encoding="utf-8")
    print(result["segment"], result["jobs"], result["paid"], result["median"])
    for region in result["regions"]:
        print(region)
    for size in (2, 3):
        rows = [e for e in result["effects"] if len(e["stack"]) == size]
        for row in rows[:2] + rows[-2:]:
            print(row)
