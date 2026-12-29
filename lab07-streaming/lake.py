import os
import sys
from pathlib import Path

os.environ["S3_ENDPOINT"] = "http://127.0.0.1:19000"
sys.path.insert(0, "../lab06-iceberg")
from iceberg import ACCESS, SECRET, BUCKET, ENDPOINT, load_catalog

DB = Path("../lab06-iceberg/work/catalog.db").resolve()
NS = Path("../lab06-iceberg/results/objects.csv").read_text().splitlines()[1].split("/")[0]


def catalog():
    assert DB.exists()
    return load_catalog("jobs", **{
        "type": "sql", "uri": "sqlite:///" + DB.as_posix(),
        "warehouse": f"s3://{BUCKET}",
        "s3.endpoint": ENDPOINT, "s3.region": "us-east-1",
        "s3.access-key-id": ACCESS, "s3.secret-access-key": SECRET,
        "py-io-impl": "iceberg.RustFileIO",
    })


def batch():
    rows = catalog().load_table(f"{NS}.silver_stream").scan().to_arrow().to_pylist()
    rows.sort(key=lambda x: (x["published"], x["vacancy_id"]), reverse=True)
    unique = {}
    for r in rows:
        unique.setdefault(r["description"], r)
    result = list(unique.values())[:150]
    assert len(result) == len({r["vacancy_id"] for r in result}) == 150
    print(f"silver_stream={len(rows)} distinct_descriptions={len(unique)} batch={len(result)}")
    return result
