import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime

import psutil
from kazoo.client import KazooClient

from coordinator import HOSTS, log_path
from pairs import REFERENCE, unpack
from storage import BUCKET, connect


def wait_log(path, pattern, child):
    deadline = time.monotonic() + 70
    while time.monotonic() < deadline:
        if path.exists():
            match = re.search(pattern, path.read_text(encoding="utf-8"))
            if match:
                return match[1]
        if child.poll() is not None:
            raise RuntimeError(f"Координатор остановлен: {path}")
        time.sleep(0.05)
    raise TimeoutError(pattern)


def trial(zk, flag):
    run = datetime.now().strftime(f"php-{flag}-%Y%m%d-%H%M%S")
    root = "/" + run
    zk.create(root)
    zk.create(root + "/epoch", b"")
    zk.create(root + "/checkpoint", b"[0,[]]")
    zk.create(root + "/result", b"")
    print(f"FENCING={flag} root={root}", flush=True)

    def launch(name):
        child = subprocess.Popen([sys.executable, "coordinator.py", root, name],
                                 env=dict(os.environ, FENCING=str(flag)))
        return child, log_path(root, name)

    a, first = launch("A")
    pid = int(wait_log(first, r"ready pid=(\d+)", a))
    wait_log(first, r"стал лидером epoch=(1)", a)
    b, second = launch("B")
    wait_log(second, r"ready pid=(\d+)", b)
    wait_log(first, r"checkpoint=(15) ", a)
    leader = psutil.Process(pid)
    leader.suspend()
    paused = time.monotonic()
    try:
        print(f"A paused monotonic={paused:.6f}", flush=True)
        elected = float(wait_log(second, r"стал лидером epoch=2 monotonic=([\d.]+)", b))
        print(f"B leader monotonic={elected:.6f} failover={elected-paused:.3f} s", flush=True)
        assert b.wait(timeout=60) == 0
        data, stat = zk.get(root + "/result")
        assert stat.version == 1 and json.loads(data)["owner"] == "B"
        print(f"B finished version=1 paused={time.monotonic()-paused:.3f} s", flush=True)
    finally:
        leader.resume()
    print("A resumed", flush=True)
    assert a.wait(timeout=45) == 0
    data, stat = zk.get(root + "/result")
    result = json.loads(data)
    print(f"pointer version={stat.version} {result}", flush=True)
    assert (stat.version, result["owner"]) == ((1, "B") if flag else (2, "A"))
    s3 = connect()

    def pairs(key):
        return unpack(json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()))

    expected = pairs(REFERENCE)
    assert pairs(result["key"]) == expected
    assert pairs(run + "/B-2.json") == expected
    assert pairs(run + "/A-1.json") == expected
    print(f"verified A, B and pointer: {len(expected)} pairs, {sum(expected.values())} total", flush=True)


if __name__ == "__main__":
    zk = KazooClient(hosts=HOSTS, timeout=10)
    zk.start()
    try:
        for mode in (0, 1):
            trial(zk, mode)
    finally:
        zk.stop()
        zk.close()
