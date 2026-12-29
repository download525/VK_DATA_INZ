import subprocess
import time
from pathlib import Path
from uuid import uuid4

cli = ["docker", "compose", "exec", "-T", "zk1", "zkCli.sh", "-server", "localhost:2181"]
log = Path("logs/ensemble.txt")
path = "/demo-" + uuid4().hex[:8]


def command(args, stdin=None):
    print("$", *args, flush=True)
    if stdin:
        print(stdin.strip())
    proc = subprocess.run(args, input=stdin, text=True, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, timeout=45)
    print(proc.stdout.strip())
    return proc.stdout


def status(i):
    return command(["docker", "compose", "exec", "-T", f"zk{i}", "zkServer.sh", "status"])


def test():
    command(["docker", "compose", "ps"])
    for i in (1, 2, 3):
        command(["docker", "compose", "exec", "-T", f"zk{i}", "cat", "/data/myid"])
        status(i)
    try:
        command(["docker", "compose", "stop", "zk3"])
        time.sleep(6)
        status(1)
        status(2)
        assert "quorum-ok" in command(cli + ["create", path, "quorum-ok"]) + command(cli + ["get", path])
        command(["docker", "compose", "stop", "zk2"])
        time.sleep(11)
        assert "Mode:" not in status(1)
        out = command(["docker", "compose", "exec", "-T", "zk1", "timeout", "8",
                       "zkCli.sh", "-server", "localhost:2181", "get", path])
        assert "\nquorum-ok\n" not in out
    finally:
        command(["docker", "compose", "start", "zk2", "zk3"])
    time.sleep(7)
    for i in (1, 2, 3):
        status(i)
    assert "quorum-ok" in command(cli + ["get", path])
    node = path + "/session"
    print("$", *cli, "(client A)")
    with subprocess.Popen(cli, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True) as client:
        client.stdin.write(f"create -e {node} temporary\n")
        client.stdin.flush()
        time.sleep(3)
        visible = command(cli + ["get", "-s", node])
        print("client A: quit")
        print(client.communicate("quit\n", timeout=15)[0])
    assert "temporary" in visible
    time.sleep(1)
    assert "Node does not exist" in command(cli + ["get", node])
    command(cli + ["delete", path])


if __name__ == "__main__":
    from contextlib import redirect_stdout
    with log.open("w", encoding="utf-8") as file, redirect_stdout(file):
        test()
