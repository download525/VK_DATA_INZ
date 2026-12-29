from pathlib import Path

import pyarrow as pa

from lake import NS, catalog
from stream import messages, now, reader

schema = pa.schema([("vacancy_id", pa.int64()), ("grade", pa.string()), ("work_format", pa.string()),
                    ("model", pa.string()), ("answered_at", pa.string())])


def save():
    table = catalog().create_table_if_not_exists(f"{NS}.answers", schema=schema)
    seen = set(table.scan().to_arrow()["vacancy_id"].to_pylist())
    client = reader("answers", "php-iceberg")
    rows = []
    for msg in messages(client):
        key = msg.value["vacancy_id"]
        if key not in seen:
            rows.append(msg.value)
            seen.add(key)
        if len(rows) == 5 or len(seen) == 150:
            if rows:
                table.append(pa.Table.from_pylist(rows, schema=schema))
                rows.clear()
            client.commit()
            print(now(), "offset", msg.offset, "stored", len(seen), flush=True)
            Path("work/stored").write_text(str(len(seen)))
        if len(seen) == 150:
            break
    client.close()


if __name__ == "__main__":
    save()
