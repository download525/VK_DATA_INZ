import csv
import io
from datetime import datetime
from zipfile import ZipFile

import pyarrow as pa
from lake import NS, batch, catalog


def matches(title):
    title = title.lower()
    return "php" in title and any(word in title for word in ("разработчик", "программист", "developer"))


def prepare():
    cat = catalog()
    original = cat.load_table(f"{NS}.silver").scan().to_arrow().to_pylist()
    raw = cat.load_table(f"{NS}.bronze").scan(selected_fields=("id", "description"))
    texts = {int(r["id"]): r["description"] for r in raw.to_arrow().to_pylist()}
    rows = {r["id"]: (r["id"], r["name"], r["published"], texts[r["id"]], "hw6")
            for r in original}
    print("silver", len(rows))
    with ZipFile("work/hh.zip") as archive:
        source = io.TextIOWrapper(archive.open("IT_vacancies_full.csv"), encoding="utf-8-sig")
        for r in csv.DictReader(source):
            if matches(r["Name"]) and r["Description"].strip():
                key = int(r["Ids"])
                day = datetime.fromisoformat(r["Published at"]).replace(tzinfo=None)
                rows.setdefault(key, (key, r["Name"], day, r["Description"], "hh2021"))
    names = ["vacancy_id", "name", "published", "description", "source"]
    data = pa.Table.from_pylist([dict(zip(names, row)) for row in rows.values()])
    assert all(r[3].strip() for r in rows.values())
    table = cat.create_table_if_not_exists(f"{NS}.silver_stream", schema=data.schema)
    table.overwrite(data)
    picked = batch()
    print("selected from hw6", sum(r["source"] == "hw6" for r in picked))
    with open("results/batch.csv", "w", newline="", encoding="utf8") as file:
        w = csv.writer(file)
        w.writerow(["vacancy_id", "published", "source", "length"])
        for r in picked:
            w.writerow([r["vacancy_id"], r["published"], r["source"], len(r["description"])])


if __name__ == "__main__":
    prepare()
