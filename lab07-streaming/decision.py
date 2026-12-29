import os
import sys
from pathlib import Path
from threading import Event

from inference import ask
from stream import messages, now, reader, writer


def decide():
    client = reader("vacancies", "php-decision")
    producer = writer()
    for msg in messages(client):
        row = msg.value
        result = ask(row, "chunks", grade=True)
        answer = {"vacancy_id": row["vacancy_id"], "grade": result["grade"],
                  "work_format": result["work_format"], "model": "FRIDA-Decisions",
                  "answered_at": now()}
        offset = producer.send("answers", answer).get(timeout=30).offset
        client.commit()
        print(answer["answered_at"], "input", msg.offset, "output", offset, "id", row["vacancy_id"],
              "parts", result["chunks"], flush=True)
        if "--pause" in sys.argv and msg.offset == 74:
            Path("work/paused").write_text(str(os.getpid()))
            Event().wait()
        if msg.offset == 149:
            break
    producer.close()
    client.close()


if __name__ == "__main__":
    decide()
