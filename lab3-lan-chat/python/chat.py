import argparse
import base64
import hashlib
import json
import os
import re
import socket
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

DEFAULT_PORT = 42424
DEFAULT_GROUP = "239.255.42.99"
PROTOCOL_VERSION = 1
JOIN_WAIT = 1.0
HEARTBEAT_INTERVAL = 5.0
PEER_TIMEOUT = 15.0
TIMER_TICK = 0.5
MAX_TEXT_CHARS = 500
MAX_DATAGRAM_BYTES = 1400
RECV_BUFFER = 65535
MULTICAST_TTL = 1
NAME_PATTERN = re.compile(r"[A-Za-z0-9_-]{1,20}")
ID_PATTERN = re.compile(r"[0-9a-f]{32}")
MAX_REASON_CHARS = 100
KDF_ITERATIONS = 200_000
KDF_SALT_PREFIX = b"lan-chat-v1|"
KEY_BYTES = 32
NONCE_BYTES = 12
TAG_BYTES = 16
LOG_DIR = "logs"
PROMPT = "> "

TYPE_FIELDS = {
    "hello": {},
    "here": {},
    "taken": {},
    "heartbeat": {},
    "bye": {},
    "msg": {"text": str},
    "pm": {"to": str, "nonce": str, "ct": str},
    "pm_err": {"to": str, "reason": str},
}


def is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def is_valid_name(value):
    return isinstance(value, str) and NAME_PATTERN.fullmatch(value) is not None


def encode_message(msg):
    return json.dumps(msg, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def parse_datagram(data):
    if len(data) > MAX_DATAGRAM_BYTES:
        return None, "too big"
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return None, "not utf-8"
    try:
        msg = json.loads(text)
    except (ValueError, RecursionError):
        return None, "bad json"
    if not isinstance(msg, dict):
        return None, "not an object"
    return msg, find_problem(msg)


def find_problem(msg):
    if not is_int(msg.get("v")) or msg["v"] != PROTOCOL_VERSION:
        return "bad version"
    kind = msg.get("type")
    if not isinstance(kind, str) or kind not in TYPE_FIELDS:
        return "unknown type"
    if not isinstance(msg.get("id"), str) or ID_PATTERN.fullmatch(msg["id"]) is None:
        return "bad id"
    if not is_valid_name(msg.get("name")):
        return "bad name"
    port = msg.get("port")
    if not is_int(port) or not 1 <= port <= 65535:
        return "bad port"
    for field, field_type in TYPE_FIELDS[kind].items():
        if not isinstance(msg.get(field), field_type):
            return "missing or bad " + field
    if kind == "msg" and not 1 <= len(msg["text"]) <= MAX_TEXT_CHARS:
        return "bad text length"
    if kind in ("pm", "pm_err") and not is_valid_name(msg["to"]):
        return "bad to"
    if kind == "pm_err" and len(msg["reason"]) > MAX_REASON_CHARS:
        return "reason too long"
    return None


class DecryptError(Exception):
    pass


def derive_key(passphrase, port):
    salt = KDF_SALT_PREFIX + str(port).encode("ascii")
    return hashlib.pbkdf2_hmac("sha256", passphrase.encode("utf-8"), salt, KDF_ITERATIONS, KEY_BYTES)


def private_aad(sender, receiver):
    return (sender + "|" + receiver).encode("utf-8")


def encrypt_private(key, sender, receiver, text):
    nonce = os.urandom(NONCE_BYTES)
    ct = AESGCM(key).encrypt(nonce, text.encode("utf-8"), private_aad(sender, receiver))
    return base64.b64encode(nonce).decode("ascii"), base64.b64encode(ct).decode("ascii")


def decrypt_private(key, sender, receiver, nonce_b64, ct_b64):
    try:
        nonce = base64.b64decode(nonce_b64, validate=True)
        ct = base64.b64decode(ct_b64, validate=True)
    except ValueError:
        raise DecryptError("bad base64")
    if len(nonce) != NONCE_BYTES:
        raise DecryptError("bad nonce")
    if len(ct) < TAG_BYTES:
        raise DecryptError("bad ciphertext")
    try:
        plain = AESGCM(key).decrypt(nonce, ct, private_aad(sender, receiver))
    except InvalidTag:
        raise DecryptError("bad tag")
    try:
        text = plain.decode("utf-8")
    except UnicodeDecodeError:
        raise DecryptError("not utf-8")
    if not 1 <= len(text) <= MAX_TEXT_CHARS:
        raise DecryptError("bad text length")
    return text


def open_group_socket(group, port, iface):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if hasattr(socket, "SO_REUSEPORT"):
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        except OSError:
            pass
    sock.bind(("", port))
    local_if = socket.inet_aton(iface or "0.0.0.0")
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, socket.inet_aton(group) + local_if)
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, MULTICAST_TTL)
    if iface:
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, local_if)
    return sock


def open_direct_socket():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    sock.bind(("", 0))
    return sock


@dataclass
class Peer:
    id: str
    ip: str
    port: int
    last_seen: float


class DatagramLog:
    def __init__(self, path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.file = open(path, "a", encoding="utf-8", buffering=1)
        self.lock = threading.Lock()

    def write(self, direction, endpoint, kind, size, note=""):
        stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        line = f"{stamp} {direction} {endpoint[0]}:{endpoint[1]} {kind} {size}B"
        if note:
            line += " " + note
        with self.lock:
            self.file.write(line + "\n")


class Chat:
    def __init__(self, name, port, passphrase, group, iface):
        self.name = name
        self.port = port
        self.group = group
        self.id = uuid.uuid4().hex
        self.key = derive_key(passphrase, port)
        self.peers = {}
        self.peers_lock = threading.Lock()
        self.print_lock = threading.Lock()
        self.state_lock = threading.Lock()
        self.joined = False
        self.refused = threading.Event()
        self.refuse_reason = ""
        self.stopping = threading.Event()
        self.log = DatagramLog(os.path.join(LOG_DIR, name + ".log"))
        self.group_sock = open_group_socket(group, port, iface)
        self.direct_sock = open_direct_socket()
        self.direct_port = self.direct_sock.getsockname()[1]

    def say(self, line):
        with self.print_lock:
            sys.stdout.write("\r" + line + "\n" + PROMPT)
            sys.stdout.flush()

    def build(self, kind, **fields):
        msg = {"v": PROTOCOL_VERSION, "type": kind, "id": self.id, "name": self.name, "port": self.direct_port}
        msg.update(fields)
        return encode_message(msg)

    def send(self, sock, data, endpoint, kind):
        try:
            sock.sendto(data, endpoint)
            self.log.write("SEND", endpoint, kind, len(data))
        except OSError as err:
            self.log.write("SEND", endpoint, kind, len(data), "error: " + str(err))

    def send_group(self, kind, **fields):
        self.send(self.group_sock, self.build(kind, **fields), (self.group, self.port), kind)

    def send_direct(self, kind, endpoint, **fields):
        self.send(self.direct_sock, self.build(kind, **fields), endpoint, kind)

    def start_receivers(self):
        for sock in (self.group_sock, self.direct_sock):
            threading.Thread(target=self.receive_loop, args=(sock,), daemon=True).start()

    def receive_loop(self, sock):
        while not self.stopping.is_set():
            try:
                data, addr = sock.recvfrom(RECV_BUFFER)
            except OSError:
                if sock.fileno() == -1:
                    return
                continue
            try:
                self.handle_datagram(data, addr)
            except Exception as err:
                self.log.write("DROP", addr, "?", len(data), "drop: internal error " + repr(err))

    def handle_datagram(self, data, addr):
        msg, problem = parse_datagram(data)
        if problem:
            kind = msg.get("type") if msg and isinstance(msg.get("type"), str) else "?"
            self.log.write("DROP", addr, kind[:20], len(data), "drop: " + problem)
            return
        if msg["id"] == self.id:
            self.log.write("RECV", addr, msg["type"], len(data), "own")
            if msg["type"] == "msg":
                self.show_general(msg)
            return
        handler = getattr(self, "on_" + msg["type"])
        problem = handler(msg, addr[0])
        if problem:
            self.log.write("DROP", addr, msg["type"], len(data), "drop: " + problem)
        else:
            self.log.write("RECV", addr, msg["type"], len(data))

    def on_hello(self, msg, ip):
        if msg["name"] == self.name:
            return self.on_name_clash(msg, ip)
        self.touch_peer(msg, ip)
        if self.joined:
            self.send_direct("here", (ip, msg["port"]))
        return None

    def on_name_clash(self, msg, ip):
        if self.joined or self.id < msg["id"]:
            self.send_direct("taken", (ip, msg["port"]))
        else:
            self.refuse(f"another peer is joining as {self.name} at the same time")
        return None

    def on_here(self, msg, ip):
        if msg["name"] == self.name:
            return "my name"
        self.touch_peer(msg, ip)
        return None

    def on_taken(self, msg, ip):
        if msg["name"] != self.name:
            return "not my name"
        if self.joined:
            return "already joined"
        self.refuse(f"the name {self.name} is already used by {ip}")
        return None

    def on_heartbeat(self, msg, ip):
        self.touch_peer(msg, ip)
        return None

    def on_bye(self, msg, ip):
        with self.peers_lock:
            peer = self.peers.get(msg["name"])
            if peer is None or peer.id != msg["id"]:
                return "unknown peer"
            del self.peers[msg["name"]]
        self.say(f"* {msg['name']} left the chat")
        return None

    def on_msg(self, msg, ip):
        self.touch_peer(msg, ip)
        self.show_general(msg)
        return None

    def on_pm(self, msg, ip):
        if msg["to"] != self.name:
            return "not for me"
        self.touch_peer(msg, ip)
        try:
            text = decrypt_private(self.key, msg["name"], self.name, msg["nonce"], msg["ct"])
        except DecryptError as err:
            reason = str(err)
            self.say(f"* drop: {reason} (private message from {msg['name']})")
            self.send_direct("pm_err", (ip, msg["port"]), to=msg["name"], reason=reason)
            return reason
        self.say(f"[private] {msg['name']}: {text}")
        return None

    def on_pm_err(self, msg, ip):
        if msg["to"] != self.name:
            return "not for me"
        self.touch_peer(msg, ip)
        self.say(f"* {msg['name']} could not read your private message ({msg['reason']}). "
                 "Check that you both use the same --pass")
        return None

    def touch_peer(self, msg, ip):
        name = msg["name"]
        if name == self.name:
            return
        with self.peers_lock:
            old = self.peers.get(name)
            if old is not None and old.id != msg["id"] and msg["type"] == "hello":
                return
            self.peers[name] = Peer(msg["id"], ip, msg["port"], time.monotonic())
        if old is None and self.joined:
            self.say(f"* {name} joined the chat")

    def remove_silent_peers(self):
        now = time.monotonic()
        with self.peers_lock:
            gone = [name for name, peer in self.peers.items() if now - peer.last_seen > PEER_TIMEOUT]
            for name in gone:
                del self.peers[name]
        for name in gone:
            self.say(f"* {name} left the chat")

    def timer_loop(self):
        next_heartbeat = time.monotonic() + HEARTBEAT_INTERVAL
        while not self.stopping.wait(TIMER_TICK):
            if time.monotonic() >= next_heartbeat:
                self.send_group("heartbeat")
                next_heartbeat += HEARTBEAT_INTERVAL
            self.remove_silent_peers()

    def refuse(self, reason):
        with self.state_lock:
            if self.joined or self.refused.is_set():
                return
            self.refuse_reason = reason
            self.refused.set()

    def join(self):
        self.send_group("hello")
        self.refused.wait(JOIN_WAIT)
        with self.state_lock:
            if self.refused.is_set():
                return False
            self.joined = True
        threading.Thread(target=self.timer_loop, daemon=True).start()
        return True

    def online_names(self):
        with self.peers_lock:
            return sorted(self.peers)

    def show_general(self, msg):
        self.say(f"[general] {msg['name']}: {msg['text']}")

    def input_loop(self):
        while True:
            try:
                line = input(PROMPT)
            except (EOFError, KeyboardInterrupt):
                line = "/quit"
            if not self.handle_line(line.strip()):
                return

    def handle_line(self, line):
        if not line:
            return True
        if line.startswith("/"):
            command, _, rest = line.partition(" ")
            handler = COMMANDS.get(command)
            if handler is None:
                self.say("* Unknown command. Type /help")
                return True
            return handler(self, rest.strip())
        self.send_general(line)
        return True

    def text_too_long(self, text):
        if len(text) > MAX_TEXT_CHARS:
            self.say(f"* Message is too long ({len(text)} characters, max {MAX_TEXT_CHARS})")
            return True
        return False

    def datagram_too_big(self, data):
        if len(data) > MAX_DATAGRAM_BYTES:
            self.say(f"* Message is too big to send ({len(data)} bytes, max {MAX_DATAGRAM_BYTES})")
            return True
        return False

    def send_general(self, text):
        if self.text_too_long(text):
            return
        data = self.build("msg", text=text)
        if self.datagram_too_big(data):
            return
        self.send(self.group_sock, data, (self.group, self.port), "msg")

    def cmd_help(self, rest):
        self.say("* Commands: /users, /msg NAME TEXT, /quit. Any other line goes to the general channel.")
        return True

    def cmd_msg(self, rest):
        name, _, text = rest.partition(" ")
        text = text.strip()
        if not name or not text:
            self.say("* Usage: /msg NAME TEXT")
            return True
        if self.text_too_long(text):
            return True
        with self.peers_lock:
            peer = self.peers.get(name)
        if peer is None:
            self.say(f"* {name} is not online. Type /users")
            return True
        nonce, ct = encrypt_private(self.key, self.name, name, text)
        data = self.build("pm", to=name, nonce=nonce, ct=ct)
        if self.datagram_too_big(data):
            return True
        self.send(self.direct_sock, data, (peer.ip, peer.port), "pm")
        self.say(f"[private to {name}] {text}")
        return True

    def cmd_users(self, rest):
        with self.peers_lock:
            rows = [f"  {name} {peer.ip}:{peer.port}" for name, peer in sorted(self.peers.items())]
        self.say("\n".join([f"* Online ({len(rows) + 1}):", f"  {self.name} (you)"] + rows))
        return True

    def cmd_quit(self, rest):
        return False

    def shutdown(self):
        if self.joined:
            self.send_group("bye")
        self.stopping.set()
        self.group_sock.close()
        self.direct_sock.close()


COMMANDS = {
    "/help": Chat.cmd_help,
    "/users": Chat.cmd_users,
    "/msg": Chat.cmd_msg,
    "/quit": Chat.cmd_quit,
}


def parse_args():
    parser = argparse.ArgumentParser(description="Chat on the local network over UDP")
    parser.add_argument("--name", required=True)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--pass", dest="passphrase", required=True, help="shared passphrase for private messages")
    parser.add_argument("--group", default=DEFAULT_GROUP)
    parser.add_argument("--iface", default=None, help="IPv4 address of the interface to use for multicast")
    args = parser.parse_args()
    if not is_valid_name(args.name):
        parser.error("name must be 1-20 characters: letters, digits, _ or -")
    if not 1 <= args.port <= 65535:
        parser.error("port must be 1..65535")
    if not args.passphrase:
        parser.error("passphrase must not be empty")
    return args


def main():
    args = parse_args()
    sys.stdout.reconfigure(errors="replace")
    try:
        chat = Chat(args.name, args.port, args.passphrase, args.group, args.iface)
    except OSError as err:
        print(f"* Cannot open the sockets: {err}")
        return 1
    chat.start_receivers()
    if not chat.join():
        print(f"* Cannot join: {chat.refuse_reason}. Choose another --name.")
        chat.shutdown()
        return 1
    others = ", ".join(chat.online_names()) or "nobody else yet"
    chat.say(f"* Joined as {chat.name} (direct port {chat.direct_port}). Online: {others}. Type /help")
    chat.input_loop()
    chat.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
