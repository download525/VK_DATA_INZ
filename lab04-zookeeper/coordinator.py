import json
import logging
import os
import sys
import time
from itertools import batched
from pathlib import Path

from kazoo.client import KazooClient
from kazoo.exceptions import BadVersionError, ConnectionLoss, NodeExistsError, SessionExpiredError

from pairs import REFERENCE, count_pairs, records, unpack
from storage import BUCKET, connect

HOSTS = ",".join(f"127.0.0.1:2218{i}" for i in (1, 2, 3))


def log_path(root, name):
    mode = "fencing" if root.startswith("/php-1-") else "no-fencing"
    directory = Path("logs") / mode
    directory.mkdir(parents=True, exist_ok=True)
    return directory / f"{root[1:]}-{name}.log"


def encoded(value):
    return json.dumps(value, ensure_ascii=False).encode()


def acquire(zk, root, name):
    while True:
        if zk.exists(root + "/leader"):
            time.sleep(0.1)
            continue
        version = zk.exists(root + "/epoch").version
        tx = zk.transaction()
        tx.create(root + "/leader", name.encode(), ephemeral=True)
        tx.set_data(root + "/epoch", name.encode(), version=version)
        results = tx.commit()
        if not any(isinstance(r, Exception) for r in results):
            return version + 1
        if not any(isinstance(r, (NodeExistsError, BadVersionError)) for r in results):
            raise RuntimeError(results)


def write(zk, root, node, value, epoch, guarded):
    if not guarded:
        return zk.set(root + node, value).version
    tx = zk.transaction()
    tx.check(root + "/epoch", version=epoch)
    tx.set_data(root + node, value)
    checked, written = tx.commit()
    if isinstance(checked, Exception):
        raise checked
    if isinstance(written, Exception):
        raise written
    return written.version


def calculate(zk, root, name, fencing):
    s3 = connect()
    rows = records(s3)
    reference = unpack(json.loads(s3.get_object(Bucket=BUCKET, Key=REFERENCE)["Body"].read()))
    logging.info("ready pid=%d timeout=10s FENCING=%d jobs=%d", os.getpid(), fencing, len(rows))
    epoch = acquire(zk, root, name)
    logging.info("стал лидером epoch=%d monotonic=%.6f", epoch, time.monotonic())
    offset, saved = json.loads(zk.get(root + "/checkpoint")[0])
    counts = unpack(saved)
    logging.info("старт с чекпоинта %d/%d, сумма=%d", offset, len(rows), sum(counts.values()))
    current = True
    for block in batched(rows[offset:], 3):
        if current:
            time.sleep(1.7)
        counts.update(count_pairs(block))
        offset += len(block)
        if current:
            try:
                data = encoded([offset, sorted(counts.items())])
                try:
                    write(zk, root, "/checkpoint", data, epoch, True)
                except (ConnectionLoss, SessionExpiredError) as error:
                    logging.warning("%s: переподключение", type(error).__name__)
                    zk.stop()
                    zk.start(timeout=15)
                    write(zk, root, "/checkpoint", data, epoch, True)
                logging.info("checkpoint=%d сумма=%d", offset, sum(counts.values()))
            except BadVersionError:
                logging.info("чекпоинт уже принадлежит новой эпохе, завершаю локальный расчёт")
                current = False
    if counts != reference:
        raise ValueError("Расхождение с ДЗ 3")
    logging.info("ДЗ 3 совпало: пар=%d сумма=%d Git+PHP=%d", len(counts),
                 sum(counts.values()), counts["git", "php"])
    key = f"{root[1:]}/{name}-{epoch}.json"
    s3.put_object(Bucket=BUCKET, Key=key, Body=encoded(sorted(counts.items())))
    pointer = encoded(dict(owner=name, epoch=epoch, key=key))
    try:
        version = write(zk, root, "/result", pointer, epoch, fencing)
        logging.info("записал результат owner=%s epoch=%d version=%d", name, epoch, version)
    except BadVersionError:
        logging.info("BadVersionError: публикация отклонена, epoch=%d", epoch)


if __name__ == "__main__":
    root, name = sys.argv[1:]
    logging.basicConfig(filename=log_path(root, name), encoding="utf-8",
                        level=logging.INFO, format="%(asctime)s %(message)s")
    logging.getLogger("kazoo").setLevel(logging.WARNING)
    client = KazooClient(hosts=HOSTS, timeout=10)
    client.start()
    try:
        calculate(client, root, name, os.environ["FENCING"] == "1")
    finally:
        client.stop()
        client.close()
