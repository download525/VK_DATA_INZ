import signal
import os
import subprocess as sp
import sys
import time
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition
from stream import SERVER, now


def start(name, script, *args):
    with open(f"logs/{name}.txt", "w", encoding="utf8") as log:
        return sp.Popen([sys.executable, "-u", script + ".py", *args], stdout=log, stderr=sp.STDOUT)


def lag(stage, group="php-decision"):
    result = sp.run(["docker", "compose", "exec", "-T", "kafka", "kafka-consumer-groups",
                     "--bootstrap-server", "kafka:9092", "--group", group, "--describe"],
                    stdout=sp.PIPE, stderr=sp.STDOUT, text=True, check=True)
    count = int(stored.read_text() or 0)
    print(now(), stage, "iceberg", count, "remaining", 150-count)
    print(result.stdout.strip(), flush=True)


def check(p):
    if p.poll() is not None and p.returncode:
        raise RuntimeError(f"{p.args}: {p.returncode}")


if __name__ == "__main__":
    client = KafkaConsumer(bootstrap_servers=SERVER)
    parts = [TopicPartition(t, 0) for t in ("vacancies", "answers")]
    assert not any(client.end_offsets(parts).values()), "Use empty topics"
    client.close()
    paused = Path("work/paused")
    assert not paused.exists()
    stored = Path("work/stored")
    stored.write_text("0")
    if start("producer", "producer").wait() != 0:
        raise RuntimeError("See service logs")
    sink = start("sink", "sink")
    begin = time.monotonic()
    print(now(), "start", flush=True)
    first = start("first", "decision", "--pause")
    time.sleep(10)
    lag("running")
    while not paused.exists() or not paused.read_text():
        check(first)
        check(sink)
        time.sleep(0.1)
    pid = int(paused.read_text())
    os.kill(pid, signal.SIGTERM)
    status = first.wait(timeout=10)
    stop = time.monotonic()
    print(now(), "terminated", pid, "exit", status, flush=True)
    paused.unlink()
    time.sleep(20)
    lag("stopped")
    time.sleep(max(0, stop+120-time.monotonic()))
    resume = time.monotonic()
    print(now(), "restart", flush=True)
    second = start("second", "decision")
    time.sleep(12)
    lag("resumed")
    if second.wait(timeout=900) != 0:
        raise RuntimeError("See service logs")
    finish = time.monotonic()
    if sink.wait(timeout=90) != 0:
        raise RuntimeError("See service logs")
    lag("final")
    lag("final", "php-iceberg")
    active = stop-begin + finish-resume
    print(f"active={active:.2f}s pause={resume-stop:.2f}s total={finish-begin:.2f}s")
    print(f"active_per_min={9000/active:.2f} overall_per_min={9000/(finish-begin):.2f}")
