import argparse
import json
import os
import queue
import random
import re
import socket
import sys
import threading
from datetime import datetime

PRODUCTS = {"coffee": 4, "tea": 3, "croissant": 2}
LOW_STOCK = 5
MAX_LINE = 1024
RECV_SIZE = 4096
QTY_RE = re.compile(r"^[0-9]+$")
STOCK_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "stock.json")

WAITING = "WAITING"
PREPARING = "PREPARING"
DONE = "DONE"
CANCELLED = "CANCELLED"

_log_lock = threading.Lock()


def log(peer, message):
    stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    with _log_lock:
        print(f"{stamp} [{peer}] {message}", flush=True)


class ProtocolError(Exception):
    pass


def parse_items(args):
    # Turns ["coffee", "2", "tea", "1"] into {"coffee": 2, "tea": 1}; repeated products are summed.
    if not args:
        raise ProtocolError("missing items")
    if len(args) % 2 != 0:
        raise ProtocolError("expected <product> <qty> pairs")
    items = {}
    for i in range(0, len(args), 2):
        product, qty_text = args[i].lower(), args[i + 1]
        if product not in PRODUCTS:
            raise ProtocolError(f"unknown product {product}")
        if not QTY_RE.match(qty_text) or int(qty_text) <= 0:
            raise ProtocolError(f"quantity must be a positive integer: {qty_text}")
        items[product] = items.get(product, 0) + int(qty_text)
    return items


class Connection:
    def __init__(self, sock, addr):
        self.sock = sock
        self.peer = f"{addr[0]}:{addr[1]}"
        # Readers and workers both write to the socket, so every send takes this lock.
        self.send_lock = threading.Lock()
        self.alive = True
        self.role = "CLIENT"
        self.orders = {}

    def send(self, line):
        data = (line + "\n").encode("utf-8")
        with self.send_lock:
            if not self.alive:
                return False
            try:
                self.sock.sendall(data)
                return True
            except OSError as exc:
                self.alive = False
                log(self.peer, f"send failed: {exc}")
                return False

    def mark_dead(self):
        with self.send_lock:
            self.alive = False


class Order:
    def __init__(self, order_id, conn, items):
        self.id = order_id
        self.conn = conn
        self.items = items
        self.seconds = sum(qty * PRODUCTS[p] for p, qty in items.items())
        self.state = WAITING
        # Set when the order is cancelled, so a worker waiting on it wakes up at once.
        self.cancel_event = threading.Event()


class Shop:
    def __init__(self, stock, stock_file=None):
        self.lock = threading.Lock()
        self.stock = stock
        self.stock_file = stock_file
        self.next_id = 1
        self.orders = queue.Queue()
        # A single provider; alerts raised while none is connected wait in pending_alerts.
        self.provider_lock = threading.Lock()
        self.provider = None
        self.pending_alerts = {}

    def save_stock(self):
        # Called with self.lock held. Write a temp file and rename it, so a crash never leaves half a file.
        if self.stock_file is None:
            return
        tmp = self.stock_file + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.stock, f)
            os.replace(tmp, self.stock_file)
        except OSError as exc:
            log("server", f"cannot save stock: {exc}")

    def menu_line(self):
        with self.lock:
            return "MENU " + " ".join(f"{p}={self.stock[p]}" for p in PRODUCTS)

    def place_order(self, conn, items):
        # Check and take every item under one lock, so two clients can never both get the last one.
        with self.lock:
            for product, qty in items.items():
                if self.stock[product] < qty:
                    return None, product, self.stock[product]
            for product, qty in items.items():
                self.stock[product] -= qty
            self.save_stock()
            order = Order(self.next_id, conn, items)
            self.next_id += 1
            conn.orders[order.id] = order
            low = [(p, self.stock[p]) for p in items if self.stock[p] < LOW_STOCK]
        for product, left in low:
            self.alert(product, left)
        return order, None, None

    def deliver(self, items):
        with self.lock:
            for product, qty in items.items():
                self.stock[product] += qty
            self.save_stock()
        with self.provider_lock:
            for product in items:
                self.pending_alerts.pop(product, None)

    def alert(self, product, left):
        with self.provider_lock:
            provider = self.provider
            if provider is None:
                self.pending_alerts[product] = left
                log("server", f"no provider, alert queued: {product} {left}")
                return
        if provider.send(f"ALERT {product} {left}"):
            log(provider.peer, f"alert sent: {product} {left}")
        else:
            with self.provider_lock:
                self.pending_alerts[product] = left

    def set_provider(self, conn):
        with self.provider_lock:
            if self.provider is not None and self.provider is not conn:
                return False
            self.provider = conn
            pending = list(self.pending_alerts)
            self.pending_alerts.clear()
        log(conn.peer, "provider connected")
        # Send the queued alerts with the current amounts, skipping products restocked meanwhile.
        for product in pending:
            with self.lock:
                left = self.stock[product]
            if left < LOW_STOCK:
                self.alert(product, left)
        return True

    def clear_provider(self, conn):
        with self.provider_lock:
            if self.provider is not conn:
                return
            self.provider = None
        log(conn.peer, "provider left, shop keeps working")

    def cancel_order(self, order):
        # The state check under the lock makes sure the stock is returned exactly once,
        # even if the worker finishes the order at the same moment.
        with self.lock:
            if order.state not in (WAITING, PREPARING):
                return False
            was = order.state
            order.state = CANCELLED
            for product, qty in order.items.items():
                self.stock[product] += qty
            self.save_stock()
            order.conn.orders.pop(order.id, None)
        order.cancel_event.set()
        log(order.conn.peer, f"order {order.id} cancelled while {was.lower()}, returned {order.items}")
        return True

    def cancel_orders(self, conn):
        with self.lock:
            orders = list(conn.orders.values())
        for order in orders:
            self.cancel_order(order)

    def enqueue(self, order):
        self.orders.put(order)

    def worker(self, number):
        name = f"worker-{number}"
        while True:
            order = self.orders.get()
            with self.lock:
                if order.state != WAITING:
                    continue
                order.state = PREPARING
            log(name, f"preparing order {order.id} for {order.conn.peer} ({order.seconds}s)")
            # Waiting on the event instead of sleeping lets a cancellation stop the work immediately.
            order.cancel_event.wait(order.seconds)
            with self.lock:
                if order.state != PREPARING:
                    log(name, f"stopped order {order.id}")
                    continue
                order.state = DONE
                order.conn.orders.pop(order.id, None)
            if order.conn.send(f"READY {order.id}"):
                log(order.conn.peer, f"order {order.id} ready")


def handle_line(shop, conn, raw):
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise ProtocolError("invalid UTF-8")
    if text.endswith("\r"):
        text = text[:-1]
    parts = text.split()
    if not parts:
        raise ProtocolError("empty command")
    cmd, args = parts[0].upper(), parts[1:]

    if cmd == "ROLE":
        if len(args) != 1 or args[0].upper() not in ("CLIENT", "PROVIDER"):
            raise ProtocolError("usage: ROLE CLIENT|PROVIDER")
        role = args[0].upper()
        if role == "PROVIDER":
            if not shop.set_provider(conn):
                raise ProtocolError("provider already connected")
        else:
            shop.clear_provider(conn)
        conn.role = role
    elif cmd == "MENU":
        if args:
            raise ProtocolError("MENU takes no parameters")
        conn.send(shop.menu_line())
    elif cmd == "ORDER":
        items = parse_items(args)
        order, short_product, left = shop.place_order(conn, items)
        if order is None:
            conn.send(f"REFUSED {short_product} {left}")
            log(conn.peer, f"order refused: {short_product} left {left}, wanted {items}")
            return True
        # ACCEPTED goes out before the order is queued, so READY can never overtake it.
        conn.send(f"ACCEPTED {order.id} {order.seconds}")
        log(conn.peer, f"order {order.id} accepted {items} ({order.seconds}s)")
        shop.enqueue(order)
    elif cmd == "DELIVER":
        if conn.role != "PROVIDER":
            raise ProtocolError("only provider can deliver")
        items = parse_items(args)
        shop.deliver(items)
        conn.send("DELIVERED")
        log(conn.peer, f"delivered {items}")
    elif cmd == "QUIT":
        if args:
            raise ProtocolError("QUIT takes no parameters")
        return False
    else:
        raise ProtocolError(f"unknown command {parts[0][:32]}")
    return True


def serve_connection(shop, conn):
    buf = b""
    discarding = False
    try:
        running = True
        while running:
            data = conn.sock.recv(RECV_SIZE)
            if not data:
                break
            buf += data
            # One recv may hold half a line or several lines, so split on b"\n" and keep the rest.
            while running:
                idx = buf.find(b"\n")
                if idx < 0:
                    if len(buf) >= MAX_LINE:
                        if not discarding:
                            conn.send("ERROR line too long")
                            log(conn.peer, "error: line too long")
                        discarding = True
                        buf = b""
                    break
                line, buf = buf[:idx], buf[idx + 1:]
                if discarding:
                    discarding = False
                    continue
                if len(line) + 1 > MAX_LINE:
                    conn.send("ERROR line too long")
                    log(conn.peer, "error: line too long")
                    continue
                try:
                    running = handle_line(shop, conn, line)
                except ProtocolError as exc:
                    conn.send(f"ERROR {exc}")
                    log(conn.peer, f"error: {exc}")
                except Exception as exc:
                    conn.send("ERROR internal error")
                    log(conn.peer, f"internal error: {exc!r}")
    except OSError as exc:
        log(conn.peer, f"connection error: {exc}")
    except Exception as exc:
        log(conn.peer, f"unexpected error: {exc!r}")
    finally:
        conn.mark_dead()
        shop.cancel_orders(conn)
        shop.clear_provider(conn)
        try:
            conn.sock.close()
        except OSError:
            pass
        log(conn.peer, "disconnected")


def random_stock():
    return {p: random.randint(10, 50) for p in PRODUCTS}


def load_stock(path):
    # Use the saved stock if the file is there and valid, otherwise start with random stock.
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        stock = {p: data[p] for p in PRODUCTS}
        if all(type(v) is int and v >= 0 for v in stock.values()):
            log("server", f"stock loaded from {path}")
            return stock
        log("server", f"{path} has invalid values, using random stock")
    except FileNotFoundError:
        log("server", "no saved stock, using random stock")
    except (OSError, ValueError, KeyError, TypeError) as exc:
        log("server", f"cannot read {path} ({exc}), using random stock")
    return random_stock()


def main():
    parser = argparse.ArgumentParser(description="Coffee shop TCP server")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--workers", type=int, default=os.cpu_count() or 1)
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be at least 1")

    shop = Shop(load_stock(STOCK_FILE), STOCK_FILE)
    with shop.lock:
        shop.save_stock()
    log("server", f"stock {shop.menu_line()}")
    for n in range(1, args.workers + 1):
        threading.Thread(target=shop.worker, args=(n,), daemon=True).start()
    log("server", f"{args.workers} workers started")

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if os.name != "nt":
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("0.0.0.0", args.port))
    listener.listen()
    # A timeout lets Ctrl+C reach the main thread on Windows too.
    listener.settimeout(1.0)
    log("server", f"listening on 0.0.0.0:{args.port}")

    try:
        while True:
            try:
                sock, addr = listener.accept()
            except socket.timeout:
                continue
            except OSError as exc:
                log("server", f"accept failed: {exc}")
                continue
            sock.settimeout(None)
            # Keepalive lets the OS notice a peer that vanished without closing the connection.
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            conn = Connection(sock, addr)
            log(conn.peer, "connected")
            try:
                threading.Thread(target=serve_connection, args=(shop, conn), daemon=True).start()
            except RuntimeError as exc:
                log(conn.peer, f"cannot start thread, closing: {exc}")
                sock.close()
    except KeyboardInterrupt:
        log("server", "shutting down")
    finally:
        listener.close()


if __name__ == "__main__":
    sys.exit(main())
