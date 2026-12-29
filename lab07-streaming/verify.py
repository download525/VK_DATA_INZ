import csv
import json
from collections import Counter
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker
from kafka import KafkaConsumer, TopicPartition

from lake import NS, batch, catalog
from stream import SERVER


def read(topic):
    schema = json.loads(Path(f"schemas/{topic}.json").read_bytes())
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    client = KafkaConsumer(bootstrap_servers=SERVER, value_deserializer=json.loads,
                           enable_auto_commit=False, consumer_timeout_ms=5000)
    part = TopicPartition(topic, 0)
    client.assign([part])
    client.seek_to_beginning(part)
    size = client.end_offsets([part])[part]
    rows = []
    for msg in client:
        validator.validate(msg.value)
        rows.append(msg.value)
        if len(rows) == size:
            break
    client.close()
    print(topic, "validated", len(rows), "end offset", size)
    assert len(rows) == size == 150
    return rows


def verify():
    expected = batch()
    sent = read("vacancies")
    answers = read("answers")
    for row, msg in zip(expected, sent):
        assert all(row[k] == msg[k] for k in ("vacancy_id", "name", "description"))
    key = "vacancy_id"
    assert [r[key] for r in sent] == [r[key] for r in answers]
    table = catalog().load_table(f"{NS}.answers")
    data = table.scan().to_arrow()
    ids = set(data[key].to_pylist())
    source = {r[key] for r in sent}
    print(NS + ".answers", "rows", len(data), "distinct", len(ids))
    print("missing", len(source-ids), "extra", len(ids-source), "duplicates", len(data)-len(ids))
    assert source == ids and len(ids) == len(data) == 150
    rows = {r[key]: r for r in data.to_pylist()}
    ordered = [rows[r[key]] for r in sent]
    assert ordered == answers
    for field in ("grade", "work_format"):
        print(field, dict(Counter(r[field] for r in ordered)))
    with open("results/answers.csv", "w", newline="", encoding="utf8") as file:
        writer = csv.DictWriter(file, fieldnames=data.column_names)
        writer.writeheader()
        writer.writerows(ordered)


if __name__ == "__main__":
    verify()
