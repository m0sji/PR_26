# Lab 2 – A Coffee Shop Server

A TCP coffee shop. The server is written in Python (standard library `socket` only), the client and the provider are one Java program (`java.net.Socket` only).

```
lab2-coffee-shop/
  PROTOCOL.md               the text protocol
  DEFENSE.md                answers to the task and control questions
  server/server.py          the server
  server/test_server.py     automated checks for the server
  client/src/CoffeeClient.java
```

## Requirements

- Python 3.8 or newer
- JDK 17 or newer (`javac` and `java` on the `PATH`)

## Build and run

### Linux / macOS

```bash
cd lab2-coffee-shop
python3 server/server.py --port 5000
```

```bash
javac -d client/out client/src/CoffeeClient.java
java -cp client/out CoffeeClient --role client --host 127.0.0.1 --port 5000
java -cp client/out CoffeeClient --role provider --host 127.0.0.1 --port 5000
```

### Windows (cmd or PowerShell)

```
cd lab2-coffee-shop
py server\server.py --port 5000
```

```
javac -d client\out client\src\CoffeeClient.java
java -cp client\out CoffeeClient --role client --host 127.0.0.1 --port 5000
java -cp client\out CoffeeClient --role provider --host 127.0.0.1 --port 5000
```

### Options

| Program | Option | Meaning |
|---|---|---|
| server | `--port P` | TCP port to listen on (required), bound on `0.0.0.0` |
| server | `--workers N` | number of workers, default = number of logical CPUs. Use a small number to show the queue in the demo. |
| client | `--role client\|provider` | default `client` |
| client | `--host H` | server address, default `127.0.0.1` |
| client | `--port P` | server port, default `5000` |

Stop the server with Ctrl+C. The stock is saved in `server/stock.json` after every change and loaded at the next start; delete the file to get a new random stock.

### Tests

```bash
python3 server/test_server.py
```

Each test starts its own server on a free port in a temp folder (the real `stock.json` is not touched) and checks: split and merged messages, the last croissant race, bad input, FIFO with more clients than workers, a killed client during preparation, provider alerts (live and pending), and the stock after a restart. It takes about 20 seconds.

## Client commands

```
MENU
ORDER coffee 2 croissant 1
DELIVER tea 20 croissant 10      (provider only)
HELP
QUIT
```

Server messages are printed as `<< ...` as soon as they arrive, also while you type. When the server goes away the client prints a message and exits.

## Demo scenarios

**Task 1 – one client.** Start the server and one client.

```
MENU                          << MENU coffee=23 tea=41 croissant=17
ORDER croissant 2 tea 1 coffee 1   << ACCEPTED 1 11   ... 11 s later << READY 1
ORDER tea 500                 << REFUSED tea 40
ORDER pizza 1                 << ERROR unknown product pizza
ORDER coffee -2               << ERROR quantity must be a positive integer: -2
```

**Task 2 – many clients.** Start the server with `--workers 2` and three clients. Each orders `ORDER coffee 2` (8 s). The first two start at once, the third waits in the queue (see `preparing order` lines in the server log) and is ready about 8 s later. While waiting, the clients can still use `MENU` and `ORDER`. The race on the last croissant is shown by `test_server.py` (`last croissant goes to one client`).

**Task 3 – provider.** With no provider connected, order croissants until fewer than 5 are left; the log says `no provider, alert queued`. Start the provider: it immediately gets `<< ALERT croissant N`. Order one more croissant from a client: the provider gets a new alert at once. `DELIVER croissant 20` → `<< DELIVERED`. The same command from a client gives `ERROR only provider can deliver`.

**Task 4 – failures.**
- Start the server with `--workers 1`, order `ORDER coffee 3` (12 s) from a client and close its window (or Ctrl+C) during preparation. The log shows `order N cancelled while preparing` and `worker-1 stopped order N`; `MENU` from another client shows the coffee back in stock, and that client's next order starts at once.
- Type garbage, very long lines or `DELIVER coffee 1` in a client: each gets `ERROR ...`, the connection stays open and other clients are not affected.
- Stop the provider: the shop keeps working, alerts are queued again.
- Stop the server: every client prints `Server closed the connection.` and exits.

**Bonus – persistence.** Note the `MENU`, stop the server with Ctrl+C, start it again: the log says `stock loaded from .../stock.json` and `MENU` is the same.

**Bonus – two languages.** The server is Python, the client and provider are Java.

## Two computers in the same network (bonus)

1. On the server machine find its LAN address: `ip -4 addr` (Linux) or `ipconfig` (Windows), e.g. `192.168.1.20`.
2. Allow incoming TCP on the port:
   - Windows (administrator prompt):
     ```
     netsh advfirewall firewall add rule name="Coffee shop 5000" dir=in action=allow protocol=TCP localport=5000
     ```
     Or accept the Windows Defender prompt for Python on a *private* network on first start. Remove the rule later with `netsh advfirewall firewall delete rule name="Coffee shop 5000"`.
   - Linux with ufw: `sudo ufw allow 5000/tcp`; with firewalld: `sudo firewall-cmd --add-port=5000/tcp`.
3. Start the server: `python3 server/server.py --port 5000` (it listens on `0.0.0.0`, all interfaces).
4. On the other machine: `java -cp client/out CoffeeClient --role client --host 192.168.1.20 --port 5000`.
5. The server log shows the remote endpoint, e.g. `[192.168.1.35:51234] connected`.

If it does not connect, check that both machines are on the same subnet, that `ping` works, and that the Wi-Fi network does not use client isolation (common on guest networks).
