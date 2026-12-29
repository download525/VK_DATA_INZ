import json
from urllib.request import Request, urlopen


def ask(row, mode, grade=False):
    data = {"name": row["name"], "description": row["description"], "mode": mode, "grade": grade}
    req = Request("http://127.0.0.1:18707/", data=json.dumps(data).encode(),
                  headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=180) as response:
        return json.load(response)
