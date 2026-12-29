import csv
import io
from urllib.parse import urlparse
from pyiceberg.io.pyarrow import PyArrowFileIO, PyArrowFile
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.csv as arrow_csv
from botocore.config import Config
from pyiceberg.catalog import load_catalog
from pyiceberg.transforms import MonthTransform

ENDPOINT = os.getenv("S3_ENDPOINT", "http://127.0.0.1:9000")
BUCKET = "iceberg-dz6"
ACCESS = os.environ["RUSTFS_ACCESS_KEY"]
SECRET = os.environ["RUSTFS_SECRET_KEY"]
RESULTS = Path("results")
RUN = datetime.now(timezone.utc).strftime("php_%Y%m%d_%H%M%S")


def storage():
    return boto3.client("s3", endpoint_url=ENDPOINT, region_name="us-east-1",
                        aws_access_key_id=ACCESS, aws_secret_access_key=SECRET,
                        config=Config(s3={"addressing_style": "path"}))


class Upload(io.BytesIO):
    def __init__(self, location):
        super().__init__()
        self.target = urlparse(location)

    def close(self):
        if not self.closed:
            storage().put_object(Bucket=self.target.netloc, Key=self.target.path.lstrip("/"),
                                 Body=self.getvalue())
        super().close()


class RustFile(PyArrowFile):
    def create(self, overwrite=False):
        if not overwrite and self.exists():
            raise FileExistsError(self.location)
        return Upload(self.location)


class RustFileIO(PyArrowFileIO):
    def new_output(self, location):
        scheme, bucket, path = self.parse_location(location, self.properties)
        return RustFile(fs=self.fs_by_scheme(scheme, bucket), location=location,
                        path=path, buffer_size=1024**2)


def catalog():
    return load_catalog("jobs", **{
        "type": "sql", "uri": "sqlite:////lab/work/catalog.db",
        "warehouse": f"s3://{BUCKET}",
        "s3.endpoint": ENDPOINT, "s3.region": "us-east-1",
        "s3.access-key-id": ACCESS, "s3.secret-access-key": SECRET,
        "py-io-impl": "iceberg.RustFileIO",
    })


def bronze(cat):
    with open("/input/jobs.csv", encoding="utf-8-sig", newline="") as src:
        names = next(csv.reader(src))
    raw = arrow_csv.read_csv(
        "/input/jobs.csv", parse_options=arrow_csv.ParseOptions(newlines_in_values=True),
        convert_options=arrow_csv.ConvertOptions(column_types={n: pa.string() for n in names}),
    )
    table = cat.create_table(f"{RUN}.bronze", schema=raw.schema)
    table.append(raw)
    print("bronze", len(raw), "rows", len(names), "string columns")
    print(table.schema())
    return table


def save_silver(cat, frame):
    schema = pa.schema([
        ("id", pa.int64()), ("name", pa.string()), ("city", pa.string()),
        ("published", pa.timestamp("us")), ("skills", pa.list_(pa.string())),
        ("currency", pa.string()), ("lower", pa.float64()), ("upper", pa.float64()),
        ("rate", pa.float64()), ("gross_rub", pa.float64()), ("net_rub", pa.float64()),
    ])
    table = cat.create_table(f"{RUN}.silver", schema=schema)
    with table.update_spec() as spec:
        spec.add_field("published", MonthTransform(), "month")
    table.append(pa.Table.from_pylist([r.asDict() for r in frame.collect()], schema=schema))
    print("silver", table.spec())
    return table


def save_objects(s3):
    with (RESULTS / "objects.csv").open("w", newline="", encoding="utf-8") as file:
        out = csv.writer(file)
        out.writerow(["key", "bytes"])
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=RUN):
            for obj in page["Contents"]:
                out.writerow([obj["Key"], obj["Size"]])
                if obj["Key"].endswith(".parquet"):
                    print(obj["Key"], obj["Size"])


def export_versions(table):
    history = []
    for snap in table.snapshots():
        item = dict(id=snap.snapshot_id, parent=snap.parent_snapshot_id,
                    time=datetime.fromtimestamp(snap.timestamp_ms / 1000, timezone.utc).isoformat(),
                    operation=snap.summary.operation.value,
                    rows=snap.summary.get("total-records"))
        history.append(item)
        print("snapshot", item)
    first = table.snapshot_by_name("hw3")
    old = table.scan(snapshot_id=first.snapshot_id).to_arrow().to_pylist()
    new = table.scan().to_arrow().to_pylist()
    for name, rows in [("hw3", old), ("current", new)]:
        print(name, "rows", len(rows), "medians", sum(r["median_net"] is not None for r in rows))
    meta = dict(hw3=first.snapshot_id, current=table.current_snapshot().snapshot_id, history=history)
    (RESULTS / "snapshots.json").write_text(json.dumps(meta, indent=2))
    print("hw3 =", meta["hw3"], "current =", meta["current"])
    return old, new
