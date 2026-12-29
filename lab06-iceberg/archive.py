import csv
import sqlite3
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from iceberg import BUCKET, RESULTS, storage


def export():
    s3 = storage()
    with (RESULTS / "objects.csv").open() as src:
        items = list(csv.DictReader(src))
    namespace = items[0]["key"].split("/")[0]
    copy = Path("work/export.db")
    with sqlite3.connect("work/catalog.db") as source, sqlite3.connect(copy) as target:
        source.backup(target)
        target.execute("DELETE FROM iceberg_tables WHERE table_namespace != ? OR table_name = 'bronze'",
                       (namespace,))
        target.execute("DELETE FROM iceberg_namespace_properties WHERE namespace != ?", (namespace,))
        target.commit()
        target.execute("VACUUM")
    with ZipFile(RESULTS / "iceberg.zip", "w", ZIP_DEFLATED) as out:
        out.write(copy, "catalog.db")
        for item in items:
            key = item["key"]
            if key.split("/")[1] in ("silver", "gold"):
                data = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                assert len(data) == int(item["bytes"])
                out.writestr(f"{BUCKET}/{key}", data)


if __name__ == "__main__":
    export()
