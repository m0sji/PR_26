import json
import os
import random
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SERVER_SRC = os.path.join(HERE, "server.py")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# Runs a copy of server.py in its own temp folder, so stock.json never touches the real one.
class Server:

    def __init__(self, workers, stock=None, folder=None):
        self.folder = folder or tempfile.mkdtemp(prefix="coffee-test-")
        shutil.copy(SERVER_SRC, self.folder)
        if stock is not None:
            with open(os.path.join(self.folder, "stock.json"), "w") as f:
                json.dump(stock, f)
        self.port = free_port()
        self.log_path = os.path.join(self.folder, "server.log")
        self.log = open(self.log_path, "w")
        self.proc = subprocess.Popen(
            [sys.executable, os.path.join(self.folder, "server.py"), "--port", str(self.port), "--workers", str(workers)],
            stdout=self.log, stderr=subprocess.STDOUT)
        deadline = time.time() + 5
        while time.time() < deadline:
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=0.2).close()
                return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("server did not start")

    def alive(self):
        return self.proc.poll() is None

    def stop(self):
        self.proc.terminate()
        self.proc.wait(5)
        self.log.close()

    def cleanup(self):
        shutil.rmtree(self.folder, ignore_errors=True)


class Client:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port))
        self.buf = b""

    def send(self, data):
        if isinstance(data, str):
            data = (data + "\n").encode("utf-8")
        self.sock.sendall(data)

    def line(self, timeout=3.0):
        self.sock.settimeout(timeout)
        while b"\n" not in self.buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("closed")
            self.buf += chunk
        line, self.buf = self.buf.split(b"\n", 1)
        return line.decode("utf-8")

    def ask(self, cmd, timeout=3.0):
        self.send(cmd)
        return self.line(timeout)

    def no_message(self, wait=0.5):
        try:
            self.line(wait)
            return False
        except socket.timeout:
            return True

    def menu(self):
        reply = self.ask("MENU").split()
        assert reply[0] == "MENU", reply
        return {k: int(v) for k, v in (p.split("=") for p in reply[1:])}

    def kill(self):
        # SO_LINGER 0 makes close() send RST, like a crashed client.
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        self.sock.close()

    def close(self):
        self.sock.close()


def check(cond, msg):
    if not cond:
        raise AssertionError(msg)


def test_partial_and_merged(srv):
    c = Client(srv.port)
    c.send(b"ME")
    time.sleep(0.3)
    c.send(b"NU")
    time.sleep(0.3)
    c.send(b"\nMENU\nMEN")
    check(c.line().startswith("MENU "), "partial message")
    check(c.line().startswith("MENU "), "merged message")
    c.send(b"U\n")
    check(c.line().startswith("MENU "), "tail of merged message")
    c.close()


def test_last_croissant(srv):
    a, b = Client(srv.port), Client(srv.port)
    check(a.menu()["croissant"] == 1, "expected one croissant")
    barrier = threading.Barrier(2)
    replies = {}

    def go(name, c):
        barrier.wait()
        replies[name] = c.ask("ORDER croissant 1")

    ts = [threading.Thread(target=go, args=(n, c)) for n, c in (("a", a), ("b", b))]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    got = sorted(r.split()[0] for r in replies.values())
    check(got == ["ACCEPTED", "REFUSED"], f"one winner expected, got {replies}")
    check("REFUSED croissant 0" in replies.values(), f"refusal text {replies}")
    a.close()
    b.close()


def test_errors(srv):
    c = Client(srv.port)
    bad = [
        "FOO", "ORDER", "ORDER coffee", "ORDER coffee 0", "ORDER coffee -1", "ORDER coffee 1.5",
        "ORDER coffee x", "ORDER pizza 1", "ORDER coffee 1 tea", "MENU now", "ROLE KING", "ROLE",
        "", "DELIVER coffee 5",
    ]
    for cmd in bad:
        reply = c.ask(cmd)
        check(reply.startswith("ERROR "), f"{cmd!r} -> {reply!r}")
    check(c.ask("DELIVER coffee 5") == "ERROR only provider can deliver", "client delivered")

    junk = bytes(b for b in os.urandom(300) if b != 0x0A) + b"\xff\xfe\n"
    c.send(junk)
    check(c.line().startswith("ERROR"), "random bytes")
    check(c.no_message(), "one error for random bytes")

    c.send(b"A" * 5000 + b"\n")
    check(c.line() == "ERROR line too long", "long line")
    check(c.no_message(), "one error for long line")
    c.send(b"B" * 3000)
    time.sleep(0.2)
    c.send(b"C" * 3000 + b"\nMENU\n")
    check(c.line() == "ERROR line too long", "long line in pieces")
    check(c.line().startswith("MENU "), "works after long line")
    check(c.ask("ORDER coffee 1 coffee 1").startswith("ACCEPTED "), "repeated product")
    check(srv.alive(), "server died")

    other = Client(srv.port)
    check(other.menu() is not None, "other client blocked")
    other.close()
    c.close()


def test_fifo(srv):
    clients = [Client(srv.port) for _ in range(3)]
    ids = []
    for c in clients:
        reply = c.ask("ORDER croissant 1")
        check(reply.startswith("ACCEPTED "), reply)
        ids.append(int(reply.split()[1]))
    start = time.time()
    times = []
    for c, oid in zip(clients, ids):
        check(c.line(10) == f"READY {oid}", "ready message")
        times.append(time.time() - start)
    check(times[0] < times[1] < times[2], f"not FIFO {times}")
    check(times[2] > 5.5, f"one worker should take ~6s, took {times[2]:.1f}")
    for c in clients:
        c.close()


def test_killed_client(srv):
    watcher = Client(srv.port)
    before = watcher.menu()
    victim = Client(srv.port)
    check(victim.ask("ORDER coffee 2").startswith("ACCEPTED "), "victim order")
    check(victim.ask("ORDER tea 1").startswith("ACCEPTED "), "victim queued order")
    time.sleep(1)
    victim.kill()
    time.sleep(0.5)
    check(watcher.menu() == before, "stock not returned")
    # The worker must be free right away, not after the 8 s coffee.
    start = time.time()
    oid = watcher.ask("ORDER croissant 1").split()[1]
    check(watcher.line(5) == f"READY {oid}", "next order")
    check(time.time() - start < 3, "worker was not interrupted")
    check(watcher.menu()["croissant"] == before["croissant"] - 1, "croissant taken")
    watcher.close()


def test_provider(srv):
    c = Client(srv.port)
    check(c.menu()["croissant"] == 6, "setup")
    check(c.ask("ORDER croissant 2").startswith("ACCEPTED "), "order 1")
    check(c.line(5).startswith("READY "), "ready 1")

    p = Client(srv.port)
    p.send("ROLE PROVIDER")
    check(p.line() == "ALERT croissant 4", "pending alert")

    second = Client(srv.port)
    check(second.ask("ROLE PROVIDER") == "ERROR provider already connected", "second provider")
    second.close()

    check(c.ask("ORDER croissant 1").startswith("ACCEPTED "), "order 2")
    check(p.line() == "ALERT croissant 3", "live alert")
    check(p.ask("DELIVER croissant 10 tea 1") == "DELIVERED", "deliver")
    check(p.menu()["croissant"] == 13, "delivered amount")

    p.kill()
    time.sleep(0.3)
    check(c.ask("ORDER croissant 2").startswith("ACCEPTED "), "shop works without provider")
    check(c.line(10).startswith("READY "), "ready without provider")
    c.close()


def test_persistence(srv):
    c = Client(srv.port)
    c.ask("ORDER coffee 3")
    stock = c.menu()
    c.close()
    srv.stop()
    with open(os.path.join(srv.folder, "stock.json")) as f:
        check(json.load(f) == stock, "file content")
    again = Server(workers=1, folder=srv.folder)
    try:
        c = Client(again.port)
        check(c.menu() == stock, "stock after restart")
        c.close()
    finally:
        again.stop()


def run(name, fn, workers, stock=None, stop=True):
    srv = Server(workers, stock)
    try:
        fn(srv)
        print(f"PASS {name}")
        return True
    except Exception as exc:
        print(f"FAIL {name}: {exc!r}")
        print(open(srv.log_path).read() if os.path.exists(srv.log_path) else "")
        return False
    finally:
        if srv.alive():
            srv.stop()
        srv.cleanup()


def main():
    random.seed()
    big = {"coffee": 50, "tea": 50, "croissant": 50}
    results = [
        run("partial and merged messages", test_partial_and_merged, 2),
        run("last croissant goes to one client", test_last_croissant, 2, {"coffee": 20, "tea": 20, "croissant": 1}),
        run("bad input gets ERROR, server stays up", test_errors, 2, big),
        run("more clients than workers, FIFO", test_fifo, 1, big),
        run("killed client returns stock", test_killed_client, 1, big),
        run("alerts and provider", test_provider, 2, {"coffee": 20, "tea": 20, "croissant": 6}),
        run("stock persists after restart", test_persistence, 1, big),
    ]
    print(f"{sum(results)}/{len(results)} passed")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
