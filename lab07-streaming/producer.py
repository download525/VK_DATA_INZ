from lake import batch
from stream import now, writer


def send():
    producer = writer()
    for row in batch():
        data = {k: row[k] for k in ("vacancy_id", "name", "description")}
        data["sent_at"] = now()
        result = producer.send("vacancies", data).get(timeout=30)
        print(data["sent_at"], result.offset, data["vacancy_id"])
    producer.close()


if __name__ == "__main__":
    send()
