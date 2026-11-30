import json
import os
import random
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

import chat

HERE = os.path.dirname(os.path.abspath(__file__))
CHAT = os.path.join(HERE, "chat.py")
JAVA_SOURCE = os.path.join(HERE, "..", "java", "src", "LanChat.java")
PYTHON_PEER = [sys.executable, "-u", CHAT]
GROUP = "239.255.42.99"
IFACE = os.environ.get("LANCHAT_TEST_IFACE", "127.0.0.1")
PASSPHRASE = "test-pass"


def free_group_port():
    return random.randint(40000, 59000)


class Peer:
    def __init__(self, workdir, name, port, passphrase=PASSPHRASE, program=PYTHON_PEER):
        self.name = name
        self.lines = []
        self.lock = threading.Lock()
        command = [*program, "--name", name, "--port", str(port), "--iface", IFACE, "--pass", passphrase]
        self.proc = subprocess.Popen(
            command, cwd=workdir, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True, encoding="utf-8", bufsize=1)
        threading.Thread(target=self.read_output, daemon=True).start()

    def read_output(self):
        for raw in self.proc.stdout:
            for part in raw.split("\r"):
                line = part.strip()
                while line.startswith(">"):
                    line = line[1:].strip()
                if line:
                    with self.lock:
                        self.lines.append(line)

    def type(self, line):
        self.proc.stdin.write(line + "\n")
        self.proc.stdin.flush()

    def output(self):
        with self.lock:
            return list(self.lines)

    def count(self, text):
        return sum(1 for line in self.output() if text in line)

    def wait_for(self, text, timeout=5.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.count(text):
                return True
            time.sleep(0.05)
        return False

    def direct_port(self):
        self.wait_for("direct port")
        for line in self.output():
            match = re.search(r"direct port (\d+)", line)
            if match:
                return int(match.group(1))
        raise AssertionError("no direct port printed")

    def stop(self):
        if self.proc.poll() is None:
            try:
                self.type("/quit")
                self.proc.wait(3)
            except (OSError, subprocess.TimeoutExpired):
                self.proc.kill()
                self.proc.wait()
        for stream in (self.proc.stdin, self.proc.stdout):
            try:
                stream.close()
            except OSError:
                pass


class ChatTestCase(unittest.TestCase):
    def setUp(self):
        self.workdir = tempfile.mkdtemp(prefix="lanchat-")
        self.port = free_group_port()
        self.peers = []

    def tearDown(self):
        for peer in self.peers:
            peer.stop()
        shutil.rmtree(self.workdir, ignore_errors=True)

    def start(self, name, wait=True, passphrase=PASSPHRASE, program=PYTHON_PEER):
        peer = Peer(self.workdir, name, self.port, passphrase, program)
        self.peers.append(peer)
        if wait:
            self.assertTrue(peer.wait_for("direct port"), peer.output())
        return peer

    def read_log(self, name):
        with open(os.path.join(self.workdir, "logs", name + ".log"), encoding="utf-8") as file:
            return file.read()

    def send_raw(self, data, endpoint):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(IFACE))
        sock.sendto(data, endpoint)
        sock.close()


class GeneralChannelTest(ChatTestCase):
    def test_general_message_reaches_everyone_once(self):
        peers = [self.start(name) for name in ("Ana", "Ion", "Maria")]
        time.sleep(0.5)
        peers[0].type("hello everyone")
        for peer in peers:
            self.assertTrue(peer.wait_for("[general] Ana: hello everyone"), peer.output())
        time.sleep(0.5)
        for peer in peers:
            self.assertEqual(peer.count("[general] Ana: hello everyone"), 1, peer.output())

    def test_long_message_is_refused_locally(self):
        ana = self.start("Ana")
        ion = self.start("Ion")
        ana.type("x" * 501)
        self.assertTrue(ana.wait_for("too long"), ana.output())
        ana.type("y" * 500)
        self.assertTrue(ion.wait_for("[general] Ana: " + "y" * 500))
        self.assertEqual(ion.count("x" * 501), 0)


class DiscoveryTest(ChatTestCase):
    def test_duplicate_name_is_refused(self):
        self.start("Ana")
        copy = self.start("Ana", wait=False)
        self.assertEqual(copy.proc.wait(5), 1)
        self.assertTrue(copy.wait_for("Cannot join"), copy.output())

    def test_same_name_at_the_same_time_leaves_one_peer(self):
        first = self.start("Bob", wait=False)
        second = self.start("Bob", wait=False)
        time.sleep(3)
        still_running = [peer for peer in (first, second) if peer.proc.poll() is None]
        self.assertEqual(len(still_running), 1, first.output() + second.output())

    def test_users_lists_everyone_within_one_second(self):
        ana = self.start("Ana")
        ion = self.start("Ion")
        maria = self.start("Maria")
        self.assertTrue(maria.wait_for("Online: Ana, Ion"), maria.output())
        for peer in (ana, ion, maria):
            peer.type("/users")
        for peer in (ana, ion, maria):
            self.assertTrue(peer.wait_for("Online (3)", timeout=1.0), peer.output())
            others = {"Ana", "Ion", "Maria"} - {peer.name}
            for name in others:
                self.assertTrue(any(re.search(rf"^{name} \d+\.\d+\.\d+\.\d+:\d+$", line)
                                    for line in peer.output()), peer.output())
        self.assertTrue(ana.wait_for("* Maria joined the chat"), ana.output())

    def test_quit_is_reported_at_once(self):
        ana = self.start("Ana")
        ion = self.start("Ion")
        ion.type("/quit")
        self.assertTrue(ana.wait_for("* Ion left the chat", timeout=2.0), ana.output())

    def test_killed_peer_is_reported_after_timeout(self):
        ana = self.start("Ana")
        ion = self.start("Ion")
        self.assertTrue(ana.wait_for("* Ion joined the chat"), ana.output())
        ion.proc.kill()
        killed_at = time.monotonic()
        self.assertTrue(ana.wait_for("* Ion left the chat", timeout=20.0), ana.output())
        elapsed = time.monotonic() - killed_at
        self.assertGreaterEqual(elapsed, 10.0)
        self.assertLessEqual(elapsed, 17.0)


class PrivateMessageTest(ChatTestCase):
    def test_private_message_reaches_only_the_receiver(self):
        ana = self.start("Ana")
        ion = self.start("Ion")
        maria = self.start("Maria")
        self.assertTrue(ana.wait_for("* Maria joined the chat"), ana.output())
        ana.type("/msg Ion see you at five")
        self.assertTrue(ion.wait_for("[private] Ana: see you at five"), ion.output())
        time.sleep(0.5)
        self.assertEqual(ion.count("[private] Ana: see you at five"), 1)
        self.assertEqual(maria.count("see you at five"), 0, maria.output())
        self.assertEqual(ana.count("[private] Ana"), 0, ana.output())
        self.assertTrue(ana.wait_for("[private to Ion] see you at five"))
        self.assertNotIn(" pm ", self.read_log("Maria"))
        self.assertEqual(len(re.findall(r" RECV \S+ pm ", self.read_log("Ion"))), 1)

    def test_wrong_passphrase_drops_private_message(self):
        ana = self.start("Ana")
        ion = self.start("Ion", passphrase="another-pass")
        self.assertTrue(ana.wait_for("* Ion joined the chat"), ana.output())
        ana.type("/msg Ion top secret")
        self.assertTrue(ion.wait_for("drop: bad tag"), ion.output())
        self.assertTrue(ana.wait_for("Ion could not read your private message (bad tag)"), ana.output())
        self.assertEqual(ion.count("top secret"), 0, ion.output())
        self.assertIn("drop: bad tag", self.read_log("Ion"))
        self.assertIsNone(ion.proc.poll())

    def test_private_text_is_not_sent_in_plaintext(self):
        sniffer = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sniffer.bind(("127.0.0.1", 0))
        sniffer.settimeout(3)
        ana = self.start("Ana")
        fake_hello = {"v": 1, "type": "hello", "id": "f" * 32, "name": "Spy", "port": sniffer.getsockname()[1]}
        self.send_raw(json.dumps(fake_hello).encode(), (GROUP, self.port))
        self.assertTrue(ana.wait_for("* Spy joined the chat"), ana.output())
        ana.type("/msg Spy plain words")
        data = b""
        while b'"pm"' not in data:
            data, _ = sniffer.recvfrom(2048)
        sniffer.close()
        msg = json.loads(data)
        self.assertNotIn(b"plain words", data)
        key = chat.derive_key(PASSPHRASE, self.port)
        self.assertEqual(chat.decrypt_private(key, "Ana", "Spy", msg["nonce"], msg["ct"]), "plain words")
        with self.assertRaises(chat.DecryptError):
            chat.decrypt_private(key, "Ana", "Ion", msg["nonce"], msg["ct"])

    def test_unknown_name_gives_local_error(self):
        ana = self.start("Ana")
        ana.type("/msg Nobody hi")
        self.assertTrue(ana.wait_for("Nobody is not online"), ana.output())


class CryptoTest(unittest.TestCase):
    def test_known_key_and_ciphertext(self):
        key = chat.derive_key("secret", 42424)
        self.assertEqual(key.hex(), "ecff39ffe950490d48dbe3bc6abbbcc7932bf1a4275711421f0f2d3ca0ac00f6")
        ct = "bbNN1/vIbxEo8XfSlH1mB1uVeJBS5CnPOteRXmz8xw=="
        self.assertEqual(chat.decrypt_private(key, "Ana", "Ion", "AAECAwQFBgcICQoL", ct), "see you at five")

    def test_fresh_nonce_for_every_message(self):
        key = chat.derive_key("secret", 42424)
        first = chat.encrypt_private(key, "Ana", "Ion", "same text")
        second = chat.encrypt_private(key, "Ana", "Ion", "same text")
        self.assertNotEqual(first[0], second[0])
        self.assertNotEqual(first[1], second[1])

    def test_bad_inputs_raise_decrypt_error(self):
        key = chat.derive_key("secret", 42424)
        nonce, ct = chat.encrypt_private(key, "Ana", "Ion", "hi")
        for args in [("!!", ct), (nonce, "%%"), ("AAAA", ct), (nonce, "AAAA"),
                     (nonce, ct[:-4] + "AAA=")]:
            with self.assertRaises(chat.DecryptError):
                chat.decrypt_private(key, "Ana", "Ion", *args)


class RobustnessTest(ChatTestCase):
    def bad_datagrams(self):
        base = {"v": 1, "type": "msg", "id": "a" * 32, "name": "Evil", "port": 5000, "text": "hi"}

        def variant(**changes):
            msg = dict(base)
            for key, value in changes.items():
                if value is None:
                    msg.pop(key)
                else:
                    msg[key] = value
            return json.dumps(msg).encode()

        return [
            os.urandom(300),
            b"\xff\xfe\xfa not utf-8",
            b"{not json",
            b"[1, 2, 3]",
            b"[" * 1000 + b"]" * 1000,
            json.dumps({**base, "text": "z" * 1500}).encode(),
            variant(v=2),
            variant(v=True),
            variant(type="shout"),
            variant(id="not-an-id"),
            variant(name=None),
            variant(port="5000"),
            variant(text=None),
            variant(text=42),
            variant(text=""),
            variant(text="t" * 501),
        ]

    def test_garbage_is_dropped_and_peers_keep_running(self):
        ana = self.start("Ana")
        ion = self.start("Ion")
        targets = [(GROUP, self.port), ("127.0.0.1", self.port),
                   ("127.0.0.1", ana.direct_port()), ("127.0.0.1", ion.direct_port())]
        bad = self.bad_datagrams()
        for target in targets:
            for data in bad:
                self.send_raw(data, target)
        time.sleep(0.5)
        for peer in (ana, ion):
            self.assertIsNone(peer.proc.poll())
            self.assertEqual(peer.count("Evil"), 0, peer.output())
        log = self.read_log("Ana")
        for reason in ("too big", "not utf-8", "bad json", "not an object", "bad version",
                       "unknown type", "bad id", "bad name", "bad port", "missing or bad text",
                       "bad text length"):
            self.assertIn("drop: " + reason, log)
        ana.type("still alive")
        self.assertTrue(ion.wait_for("[general] Ana: still alive"), ion.output())
        self.assertTrue(ana.wait_for("[general] Ana: still alive"), ana.output())


@unittest.skipUnless(shutil.which("javac") and shutil.which("java"), "Java 17 is not installed")
class JavaInteropTest(ChatTestCase):
    def setUp(self):
        super().setUp()
        classes = os.path.join(self.workdir, "classes")
        subprocess.run(["javac", "-d", classes, JAVA_SOURCE], check=True)
        self.java_peer = ["java", "-cp", classes, "LanChat"]

    def test_python_and_java_chat_together(self):
        ana = self.start("Ana")
        jon = self.start("Jon", program=self.java_peer)
        self.assertTrue(jon.wait_for("Online: Ana"), jon.output())
        self.assertTrue(ana.wait_for("* Jon joined the chat"), ana.output())
        ana.type("hi from python")
        jon.type("hi from java, ăîșț ✓")
        for peer in (ana, jon):
            self.assertTrue(peer.wait_for("[general] Ana: hi from python"), peer.output())
            self.assertTrue(peer.wait_for("[general] Jon: hi from java, ăîșț ✓"), peer.output())
        ana.type("/msg Jon secret for java")
        jon.type("/msg Ana secret for python")
        self.assertTrue(jon.wait_for("[private] Ana: secret for java"), jon.output())
        self.assertTrue(ana.wait_for("[private] Jon: secret for python"), ana.output())
        jon.type("/users")
        self.assertTrue(jon.wait_for("Online (2)"), jon.output())
        time.sleep(0.5)
        for peer in (ana, jon):
            self.assertEqual(peer.count("[general] Ana: hi from python"), 1, peer.output())
            self.assertEqual(peer.count("[general] Jon: hi from java"), 1, peer.output())

    def test_java_refuses_taken_name_and_drops_wrong_key(self):
        self.start("Ana")
        copy = self.start("Ana", wait=False, program=self.java_peer)
        self.assertEqual(copy.proc.wait(10), 1)
        self.assertTrue(copy.wait_for("Cannot join"), copy.output())
        jon = self.start("Jon", passphrase="other", program=self.java_peer)
        ana = self.peers[0]
        self.assertTrue(ana.wait_for("* Jon joined the chat"), ana.output())
        ana.type("/msg Jon hidden")
        self.assertTrue(jon.wait_for("drop: bad tag"), jon.output())
        self.assertTrue(ana.wait_for("Jon could not read your private message"), ana.output())
        self.assertEqual(jon.count("hidden"), 0)

    def test_java_survives_garbage(self):
        jon = self.start("Jon", program=self.java_peer)
        ana = self.start("Ana")
        bad = RobustnessTest.bad_datagrams(self)
        for target in [(GROUP, self.port), ("127.0.0.1", jon.direct_port())]:
            for data in bad:
                self.send_raw(data, target)
        time.sleep(0.5)
        self.assertIsNone(jon.proc.poll())
        self.assertEqual(jon.count("Evil"), 0, jon.output())
        log = self.read_log("Jon")
        for reason in ("too big", "not utf-8", "bad json", "not an object", "bad version",
                       "unknown type", "bad id", "bad name", "bad port", "missing or bad text",
                       "bad text length"):
            self.assertIn("drop: " + reason, log)
        jon.type("still alive")
        self.assertTrue(ana.wait_for("[general] Jon: still alive"), ana.output())

    def test_java_timeout_and_quit(self):
        jon = self.start("Jon", program=self.java_peer)
        ana = self.start("Ana")
        maria = self.start("Maria")
        self.assertTrue(jon.wait_for("* Maria joined the chat"), jon.output())
        maria.type("/quit")
        self.assertTrue(jon.wait_for("* Maria left the chat", timeout=2.0), jon.output())
        ana.proc.kill()
        self.assertTrue(jon.wait_for("* Ana left the chat", timeout=20.0), jon.output())


if __name__ == "__main__":
    unittest.main(verbosity=2)
