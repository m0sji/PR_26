import argparse
import json
import os
import re
import socket
import sys
import threading
import uuid
from datetime import datetime

DEFAULT_PORT = 42424
DEFAULT_GROUP = "239.255.42.99"
PROTOCOL_VERSION = 1
MAX_TEXT_CHARS = 500
MAX_DATAGRAM_BYTES = 1400
RECV_BUFFER = 65535
MULTICAST_TTL = 1
NAME_PATTERN = re.compile(r"[A-Za-z0-9_-]{1,20}")
ID_PATTERN = re.compile(r"[0-9a-f]{32}")
LOG_DIR = "logs"
PROMPT = "> "

TYPE_FIELDS = {
    "msg": {"text": str},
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
    return None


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
    def __init__(self, name, port, group, iface):
        self.name = name
        self.port = port
        self.group = group
        self.id = uuid.uuid4().hex
        self.print_lock = threading.Lock()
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

    def on_msg(self, msg, ip):
        self.show_general(msg)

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
        self.say("* Commands: /quit. Any other line goes to the general channel.")
        return True

    def cmd_quit(self, rest):
        return False

    def shutdown(self):
        self.stopping.set()
        self.group_sock.close()
        self.direct_sock.close()


COMMANDS = {
    "/help": Chat.cmd_help,
    "/quit": Chat.cmd_quit,
}


def parse_args():
    parser = argparse.ArgumentParser(description="Chat on the local network over UDP")
    parser.add_argument("--name", required=True)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--group", default=DEFAULT_GROUP)
    parser.add_argument("--iface", default=None, help="IPv4 address of the interface to use for multicast")
    args = parser.parse_args()
    if not is_valid_name(args.name):
        parser.error("name must be 1-20 characters: letters, digits, _ or -")
    if not 1 <= args.port <= 65535:
        parser.error("port must be 1..65535")
    return args


def main():
    args = parse_args()
    sys.stdout.reconfigure(errors="replace")
    try:
        chat = Chat(args.name, args.port, args.group, args.iface)
    except OSError as err:
        print(f"* Cannot open the sockets: {err}")
        return 1
    chat.start_receivers()
    chat.say(f"* Chatting as {chat.name} (direct port {chat.direct_port}). Type /help")
    chat.input_loop()
    chat.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
