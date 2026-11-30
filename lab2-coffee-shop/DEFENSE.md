# Defense notes

Code references: `server.py` is `server/server.py`, `CoffeeClient` is `client/src/CoffeeClient.java`. Line numbers are approximate.

## Overview of the server

- `main()` – parses `--port` / `--workers`, loads the stock (`load_stock`), starts the workers (`Shop.worker`), binds a listening socket on `0.0.0.0` and runs the accept loop in the main thread. Each accepted socket gets `SO_KEEPALIVE`, a `Connection` object and its own reader thread running `serve_connection`.
- `Connection` – socket, `peer` ("ip:port"), `send_lock`, `alive` flag, `role`, `orders` (its unfinished orders by id). All writes go through `Connection.send`.
- `Shop` – the shared state: `stock`, `next_id`, the FIFO `queue.Queue` of orders, all guarded by `Shop.lock`; the provider reference and `pending_alerts`, guarded by `Shop.provider_lock`.
- `Order` – id, owner connection, items, `seconds`, `state` (`WAITING → PREPARING → DONE` or `→ CANCELLED`) and `cancel_event`.

## Task 1 – One client

**1. How does the code cut the bytes into messages? Two pieces / two messages in one receive?**
`serve_connection` (≈ line 282) keeps a per-connection byte buffer `buf`. Each `recv(4096)` is appended to it, then the inner loop does `buf.find(b"\n")`:
- no `\n` yet → the message is not complete; keep the bytes and call `recv` again (two pieces are joined in `buf`);
- `\n` found → the bytes before it are one message (`handle_line`), the rest stays in `buf` and the loop looks for the next `\n` (two messages in one receive are handled one after another).
A line is limited to 1024 bytes: if `buf` reaches 1024 bytes without `\n`, the server answers `ERROR line too long`, sets `discarding` and drops bytes until the next `\n`. Decoding to UTF-8 is done per complete line in `handle_line`, so a multi-byte character split between two `recv` calls is never broken.

**2. Why answer at once and say READY later? What would the client see otherwise?**
`handle_line` for `ORDER` sends `ACCEPTED <id> <seconds>` right after `Shop.place_order` took the stock, and only puts the order in the queue (`shop.enqueue`); a worker sends `READY <id>` later. If the server waited for the preparation before answering, the client would see nothing for up to minutes (plus the time spent in the queue), could not tell "accepted" from "server is stuck", and its reader thread would be blocked, so it could not ask for the menu or order again. The early answer also tells it the order number, needed to match `READY` messages when it has several orders.

## Task 2 – Many clients

**1. Shared data and how it is protected**

| Data | Shared by | Protection |
|---|---|---|
| `Shop.stock`, `Shop.next_id`, `stock.json` | readers (ORDER, MENU, DELIVER, disconnect), workers | `Shop.lock` |
| `Order.state` | reader (cancel), worker | `Shop.lock` – every state change happens under it |
| `Connection.orders` | reader, worker (removes finished orders), cancel | `Shop.lock` |
| order queue | readers (put), workers (get) | `queue.Queue` has its own internal lock and condition |
| socket writes of one connection | its reader, any worker (READY), the thread raising an alert | `Connection.send_lock` |
| `Connection.alive` | reader, workers | `send_lock` |
| `Shop.provider`, `Shop.pending_alerts` | all readers (alerts, ROLE, disconnect) | `Shop.provider_lock` |
| log output | everybody | `_log_lock` in `log()` |

**2. Two clients order the last croissant at the same moment, without protection**
Stock: croissant = 1. Threads A and B each run "check, then take":
1. A reads `stock["croissant"]` = 1, `1 >= 1`, check passes.
2. The scheduler switches to B. B reads 1, check passes.
3. A writes `1 - 1 = 0`, answers `ACCEPTED`.
4. B writes `0 - 1 = -1` (or, if it computed from its old read, `1 - 1 = 0` and a decrement is lost), answers `ACCEPTED`.
Both clients get the croissant that exists once; the stock is negative or wrong.
In `Shop.place_order` (≈ line 121) the check of *all* items and the subtraction are inside one `with self.lock:` block, so B can only check after A has subtracted: B sees 0 and gets `REFUSED croissant 0`. This is tested by `test_last_croissant` in `test_server.py`.

**3. A worker sends READY while the client's reader thread reads the same connection**
Reading and writing a TCP socket from two threads is fine (the two directions are independent). What matters is the writers: the reader thread also writes (`MENU`, `ACCEPTED`, `ERROR`) and so do the workers (`READY`) and alerts. `sendall` may write a line in several system calls, so two threads writing at the same time could interleave bytes in the middle of a line. Every write goes through `Connection.send`, which holds `send_lock` for the whole `sendall`, so lines are never mixed. `send` also checks `alive` and catches `OSError`, so a worker writing to a client that just disconnected does not crash. And `ACCEPTED` is sent before the order is queued, so `READY` can never arrive before `ACCEPTED`.

**4. Why one worker per CPU core? What with twice as many?**
The lab models a kitchen with a fixed capacity: one worker per core is the number of orders that could really be computed in parallel if the preparation were CPU work. In our simulation the workers only wait (`Event.wait`), using no CPU, so twice as many workers would simply prepare twice as many orders at the same time: shorter queue, faster service, nearly no extra cost (each thread is some memory). With real CPU-bound preparation, more workers than cores would not finish more work: they would share the cores, each order would take longer and context switches would add overhead. Default is `os.cpu_count()`; `--workers` exists only to show the queue in the demo.

## Task 3 – The provider

**1. How does the server know which connection is the provider?**
The provider sends `ROLE PROVIDER` as its first line (`CoffeeClient.run` sends `ROLE <role>`). `handle_line` calls `Shop.set_provider(conn)`, which under `provider_lock` stores this `Connection` in `Shop.provider` (a second provider gets `ERROR provider already connected`) and sets `conn.role = "PROVIDER"`. `DELIVER` checks `conn.role != "PROVIDER"` → `ERROR only provider can deliver`. Alerts are sent to `Shop.provider`. On disconnect `clear_provider(conn)` resets it to `None`.

**2. A delivery and an order change the stock at the same moment – no change is lost**
Both `Shop.deliver` and `Shop.place_order` modify `self.stock` only inside `with self.lock:`. `stock[p] += qty` is a read-modify-write; without the lock: stock 10, delivery reads 10, order reads 10, delivery writes 30 (+20), order writes 8 (-2) → the delivery is lost. With the lock one of them runs first completely: 10 → 30 → 28 or 10 → 8 → 28; both changes are always in the result. `cancel_order` (returning stock) uses the same lock.

**3. Which thread sends the alert, and when?**
The reader thread of the client whose order made the product drop below 5. In `Shop.place_order`, still under the lock, it records which ordered products are now `< LOW_STOCK` (5); after releasing the lock it calls `Shop.alert` for each, which sends `ALERT <product> <left>` to the provider right away, before that client gets `ACCEPTED`. If no provider is connected (or the send fails), the alert is stored in `pending_alerts`. When a provider sends `ROLE PROVIDER`, its own reader thread, in `set_provider`, takes the pending products and sends an alert for each one that is still below 5 with the current amount. A delivery removes the delivered products from `pending_alerts`.

## Task 4 – When things go wrong

**1. How does the server notice a client disappeared? Which at once, which not?**
In `serve_connection`, the reader thread is always blocked in `recv`:
- the client closes the socket or its process ends/is killed → the OS sends FIN → `recv` returns `b""` → loop ends, noticed at once;
- the connection is reset (RST, e.g. killed with unsent data, or `SO_LINGER 0`) → `recv` raises `ConnectionResetError` (an `OSError`) → noticed at once;
- a write to a dead client fails → `Connection.send` catches `OSError` and marks the connection dead.
In all cases the `finally:` block runs: `mark_dead`, `cancel_orders`, `clear_provider`, `close`, log line.
**Not noticed at once:** the network disappears (cable pulled, Wi-Fi gone, machine powered off). No FIN or RST is sent, so `recv` just keeps waiting. `SO_KEEPALIVE` is enabled on every client socket (in `main`), so the OS sends probes after the connection has been idle; with default settings that takes about 2 hours on Linux and Windows, then `recv` fails with a timeout error and the normal cleanup runs. A `READY` sent in the meantime would also eventually fail after TCP retransmissions time out (minutes).

**2. A client disappears while a worker is preparing its order**
The worker in `Shop.worker` (≈ line 208) does not `sleep`; it waits with `order.cancel_event.wait(order.seconds)`. When the reader thread detects the disconnect it calls `Shop.cancel_orders(conn)` → `Shop.cancel_order(order)` for every unfinished order of that connection. Under `Shop.lock`, if the state is `WAITING` or `PREPARING`, it sets `CANCELLED`, adds the items back to `stock`, saves the stock, then sets `cancel_event`. The worker wakes up at once, sees under the lock that the state is no longer `PREPARING`, logs `stopped order N` and takes the next order from the queue. Orders still in the queue are `CANCELLED` too; when a worker later gets them, it sees `state != WAITING` and skips them. Because the state is checked and changed under the same lock in both places, the stock is returned exactly once, even if the preparation finishes at the same moment (then either the worker sets `DONE` first and nothing is returned, or the cancel wins and the worker does not send `READY`). The prepared work is lost: the products are just back in stock.

**3. Why must the client receive and read the keyboard at the same time? How?**
`READY` and `ALERT` arrive whenever the server decides, not as answers to what the user typed. If the client only read the socket after the user pressed Enter, those messages would sit unseen while the user is thinking, and the provider could not react to alerts. A single thread cannot block on both stdin and the socket. `CoffeeClient.run` starts a separate `receiver` thread (`receiveLoop`) that blocks on `in.readLine()` from the socket and prints every line immediately; the main thread blocks on `stdin.readLine()` and sends commands (`send` is `synchronized`). When `readLine()` returns `null` (server closed) or throws (reset), `receiveLoop` prints a message, closes the socket and calls `System.exit(0)`.

**Invalid input** – `handle_line` raises `ProtocolError` for unknown commands, wrong/missing parameters, unknown products, non-positive or non-integer quantities, empty lines and invalid UTF-8 → `ERROR <reason>`. Too-long lines are handled in `serve_connection`. Any other exception in a command is caught (`ERROR internal error`), and the whole reader is wrapped in `try/except/finally`, so one connection can never stop the server or another client's thread.

## Control questions

**1. Listening socket vs. sockets returned by accept; how many with five clients and the provider?**
The listening socket (`listener` in `main`) is bound to `0.0.0.0:<port>` and only accepts new connections; no data goes through it. `accept()` returns a new connected socket for each client, identified by the client's address and port, used for `recv`/`sendall` with that client only. With five clients and the provider: 1 listening socket + 6 connected sockets = 7 (plus 6 reader threads and N worker threads).

**2. Why is one send not one receive? How does the protocol deal with it?**
TCP is a byte stream, not a message service: it has no message boundaries. The sender's OS may split one `send` into several segments (MSS, Nagle, a full buffer) or merge several sends into one segment, and the receiver's `recv` returns whatever bytes are available, up to its buffer size. So one `recv` can contain half a message or several messages. The protocol marks the end of each message with `\n`, and the server cuts the stream with a buffer (see Task 1, question 1). The Java client uses `BufferedReader.readLine()`, which does the same.

**3. recv returns 0 / fails with connection reset**
Returning 0 bytes (`b""` in Python, `readLine() == null` in Java) means the peer closed its sending side in an orderly way (FIN): no more data will come. It is not an error; the server ends the reader loop. A reset (`ConnectionResetError`, `WSAECONNRESET` on Windows) means the peer's TCP aborted the connection with RST: the process was killed with unread data, the socket was closed with linger 0, or the peer machine no longer knows this connection. Data still in flight may be lost. In both cases `serve_connection` runs the same cleanup in `finally`.

**4. Producer–consumer**
The order queue: `Shop.orders`, a `queue.Queue` (FIFO, thread-safe, blocking `get`).
Producers: the reader threads of the clients (`handle_line` → `shop.enqueue(order)` after an `ORDER` is accepted).
Consumers: the N worker threads (`Shop.worker`, `self.orders.get()`), each takes the oldest order and prepares it. When the queue is empty the workers block in `get()` without using CPU.

**5. Cost of a thread waiting for a client; 1000 clients?**
A thread blocked in `recv` uses no CPU, but it has a stack (reserved virtual memory, up to 8 MB on Linux, typically tens of KB actually used), a kernel object and a scheduler entry. With 1000 clients there would be 1000 reader threads: about a gigabyte of reserved address space, more memory, more context switches when many are active, and in CPython the GIL serialises the Python code anyway. It still works, but it does not scale to tens of thousands. The alternative is I/O multiplexing: one or a few threads using `select`/`selectors` (epoll on Linux, IOCP on Windows) to wait on many sockets, with non-blocking sockets and the same per-connection buffers. The workers stay the same.

**6. A race condition without the locks**
Besides the last croissant (Task 2, question 2) and the lost delivery (Task 3, question 2): cancel vs. finish of the same order.
1. The worker's `cancel_event.wait` times out; the order is complete.
2. At the same moment the client disconnects; its reader runs `cancel_order`, sees state `PREPARING`, and starts returning the products.
3. The worker sets state `DONE` and sends `READY`.
Without the lock the products are returned to stock *and* the order counts as delivered (stock grows out of nothing); or two cancellations (disconnect handling twice) return the stock twice. In the code both `Shop.worker` and `Shop.cancel_order` check and change `order.state` under `Shop.lock`, so only one of them wins.
Another one without `send_lock`: a worker sending `READY 7\n` and the reader sending `MENU coffee=...\n` at the same time could produce `MENU coffREADY 7\nee=...`.

**7. What identifies a TCP connection? Five clients on the same machine, one server port?**
A connection is identified by the 4-tuple (protocol TCP) source IP, source port, destination IP, destination port. Five clients on one machine all connect to `serverIP:5000`, but the client OS gives each of them a different ephemeral source port (e.g. 51234, 51235, ...), so the five tuples are different. The server's `accept` creates one socket per tuple. That is why the log shows `127.0.0.1:51234`, `127.0.0.1:51235`, ... as peer endpoints.

## Bonus

- **Two computers:** the server binds `0.0.0.0` (all interfaces), the client takes `--host`. Setup and firewall rules are in `README.md`.
- **Persistence:** `Shop.save_stock` writes `stock.json.tmp` and renames it over `stock.json` with `os.replace` (atomic on the same file system), always while `Shop.lock` is held, after every order, cancellation and delivery. `load_stock` reads it at start; a missing or broken file falls back to random stock. Tested by `test_persistence`.
- **Two languages:** server in Python, client/provider in Java; they only share the text protocol in `PROTOCOL.md`.

## Known limits

- A client that never reads its socket could, after its receive buffer and the server's send buffer fill up, block a worker in `sendall` while it sends `READY`. With one short line per order this needs thousands of unread messages.
- A vanished network peer is found only by keepalive (about 2 hours by default), see Task 4, question 1.
