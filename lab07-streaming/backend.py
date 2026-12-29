import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from frida_decisions import OnnxJudge
from tokenizers import Tokenizer

model = OnnxJudge.from_pretrained("work/frida" if Path("work/frida").exists()
                                  else "ai-forever/FRIDA-Decisions", threads=6, state_max=384)
tokens = Tokenizer.from_file("work/frida/tokenizer.json")
questions = {
    "grade": {"type": "choice", "instructions": "Какой уровень требуется на этой позиции? Учитывай название и опыт.",
              "criteria": {"junior": "начинающий, до года опыта", "middle": "самостоятельный разработчик, опыт от 1 до 3 лет",
                           "senior": "старший разработчик, глубокая экспертиза", "lead": "руководитель команды разработки"}},
    "work": {"type": "choice", "instructions": "Где предстоит работать? Нужны явные условия. Наличие офиса у компании не означает работу в офисе.",
             "criteria": {"remote": "можно работать полностью удалённо", "hybrid": "сочетание офиса и работы из дома",
                          "office": "обязательная работа в офисе", "unknown": "формат работы не указан"}},
}
labels = {"remote": "удалённо", "hybrid": "гибрид", "office": "офис", "unknown": "не указано"}


def predict(data):
    text = data["name"] + "\n" + data["description"]
    chunks = [text]
    if data["mode"] == "chunks":
        offsets = tokens.encode(text, add_special_tokens=False).offsets
        chunks = [text[offsets[i][0]:offsets[min(i+359, len(offsets)-1)][1]]
                  for i in range(0, len(offsets), 330) if i == 0 or i+30 < len(offsets)]
    q = questions if data.get("grade") else {"work": questions["work"]}
    results = [model.judge({"state": part, "questions": q}) for part in chunks]
    formats = [r["answers"]["work"]["choice"] for r in results]
    choice = next(f for f in ("hybrid", "remote", "office", "unknown") if f in formats)
    out = {"work_format": labels[choice], "chunks": len(chunks),
           "truncated": any(r["usage"]["state_truncated"] for r in results)}
    if "grade" in q:
        out["grade"] = results[0]["answers"]["grade"]["choice"]
    return out


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        payload = json.dumps(predict(data)).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


if __name__ == "__main__":
    print("FRIDA-Decisions ONNX ready", flush=True)
    HTTPServer(("127.0.0.1", 18707), Handler).serve_forever()
