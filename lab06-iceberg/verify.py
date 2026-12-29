from collections import defaultdict
from itertools import combinations
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from pyiceberg.catalog import load_catalog
from pyiceberg.io.pyarrow import PyArrowFileIO


class LocalFiles(PyArrowFileIO):
    def new_input(self, location):
        path = Path(self.properties["directory"]) / location.removeprefix("s3://")
        return super().new_input(str(path))


def check(directory):
    cat = load_catalog("jobs", **{
        "type": "sql", "uri": f"sqlite:///{directory}/catalog.db",
        "directory": directory, "py-io-impl": "verify.LocalFiles",
    })
    ns, = cat.list_namespaces()
    silver = cat.load_table((*ns, "silver")).scan().to_arrow().to_pylist()
    gold = cat.load_table((*ns, "gold"))
    print("silver", len(silver), "rows")
    groups = defaultdict(list)
    for row in silver:
        for size in (1, 2, 3):
            for stack in combinations(row["skills"], size):
                groups[stack].append(row["net_rub"])
    for name, threshold in [("hw3", 30), ("main", 10)]:
        snapshot = gold.snapshot_by_name(name)
        rows = gold.scan(snapshot_id=snapshot.snapshot_id).to_arrow().to_pylist()
        assert len(rows) == len(groups)
        for row in rows:
            values = groups[tuple(row["stack"])]
            paid = [x for x in values if x is not None]
            assert (len(values), len(paid)) == (row["vacancies"], row["paid"])
            if len(paid) >= threshold:
                assert abs(median(paid) - row["median_net"]) < 0.006
            else:
                assert row["median_net"] is None
        print(name, snapshot.snapshot_id, "rows", len(rows), "checked", len(groups))
        for size in (1, 2, 3):
            subset = [r for r in rows if r["size"] == size]
            print("size", size, "medians", sum(r["median_net"] is not None for r in subset),
                  "max_paid", max(r["paid"] for r in subset))
        for stack in (["php"], ["git", "php"], ["git", "laravel", "php"]):
            print(next(r for r in rows if r["stack"] == stack))


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        with ZipFile("results/iceberg.zip") as archive:
            archive.extractall(directory)
        check(directory)
