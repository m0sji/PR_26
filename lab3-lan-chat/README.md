# Lab 3 – A Local Network Chat

A serverless chat for the local network over UDP. Every running copy is a peer.
The general channel goes to a multicast group, private messages go by unicast to
one peer and are encrypted with AES-256-GCM. There are two compatible
implementations: Python (`socket` module) and Java 17 (`DatagramSocket` /
`MulticastSocket`). They chat together in the same session.

```
lab3-lan-chat/
  FORMAT.md               datagram format and crypto parameters (the contract)
  DEFENSE.md              answers to the task and control questions, how to make changes
  python/chat.py          the Python peer
  python/requirements.txt
  python/test_chat.py     automated checks (Python peers, and Java peers if a JDK is installed)
  java/src/LanChat.java   the Java peer (standard library only)
```

## Requirements

- Python 3.8 or newer, with the `cryptography` package (AES-GCM)
- JDK 17 or newer for the Java peer (`javac` and `java` on the `PATH`)

## Setup

### Linux / macOS

```bash
cd lab3-lan-chat
python3 -m venv .venv
source .venv/bin/activate
pip install -r python/requirements.txt
javac -d java/out java/src/LanChat.java
```

### Windows (PowerShell or cmd)

```
cd lab3-lan-chat
py -m venv .venv
.venv\Scripts\activate
pip install -r python\requirements.txt
javac -d java\out java\src\LanChat.java
```

For non-Latin letters in the Windows console, run `chcp 65001` first.

## Running

```
python python/chat.py --name Ana --port 42424 --pass "our secret"
java -cp java/out LanChat --name Ion --port 42424 --pass "our secret"
```

(`java java/src/LanChat.java ...` also works without compiling.)

| Option | Meaning |
|---|---|
| `--name NAME` | your nickname, 1-20 letters, digits, `_` or `-`; must be unique in the chat |
| `--port PORT` | the chat port, the same for every peer (default 42424) |
| `--pass PASSPHRASE` | shared passphrase for private messages, the same for every peer |
| `--group ADDR` | multicast group (default 239.255.42.99) |
| `--iface IP` | IPv4 address of the network card to use for multicast |

Commands inside the chat:

| Input | What it does |
|---|---|
| `text` | sends `text` to everybody |
| `/msg NAME text` | sends an encrypted private message to `NAME` only |
| `/users` | lists the peers online with their endpoints |
| `/help` | lists the commands |
| `/quit` | says goodbye and exits (Ctrl+D / Ctrl+Z also quits) |

Each peer writes `logs/<name>.log` in the folder it was started from: one line
per datagram sent, received or dropped:

```
2026-11-30 23:38:30.336 SEND 239.255.42.99:42424 msg 103B
2026-11-30 23:38:30.336 RECV 192.168.1.12:42424 msg 103B own
2026-11-30 23:38:31.010 RECV 192.168.1.20:42424 heartbeat 88B
2026-11-30 23:38:32.501 DROP 192.168.1.20:51233 pm 230B drop: bad tag
2026-11-30 23:38:33.002 DROP 192.168.1.66:40001 ? 300B drop: not utf-8
```

## Several peers on one computer

Open one terminal per peer, all with the same `--port` and `--pass` and different
names:

```
python python/chat.py --name Ana --port 42424 --pass secret
python python/chat.py --name Ion --port 42424 --pass secret
java -cp java/out LanChat --name Maria --port 42424 --pass secret
```

They all bind the chat port with `SO_REUSEADDR`, all receive the general
channel, and each gets its own direct port for private messages (shown at start
and in `/users`).

## Two or more computers

1. Connect them to the same network (same Wi-Fi or switch, same subnet).
2. Open the firewall (below).
3. Start the chat on each computer with the same `--port` and `--pass`.
4. If a computer has several network cards (Wi-Fi + Ethernet, VirtualBox,
   Hyper-V, WSL, Docker, VPN), pass the address of the card on the shared
   network: `--iface 192.168.1.20`. Find it with `ipconfig` (Windows) or
   `ip -4 addr` (Linux). Windows often picks a virtual adapter for multicast,
   so on Windows `--iface` is usually needed.

**Phone hotspot tip.** Many university and office Wi-Fi networks block multicast
and traffic between clients ("client isolation"). If the peers do not see each
other, turn on the hotspot of a phone, connect all computers to it and try
again. It lets multicast through.

## Firewall

The chat receives on the chat port (multicast) and on a random direct port
(replies to `hello`, private messages), so allow incoming UDP for the program or
from the local network, not only for port 42424.

Windows (as Administrator). When Windows asks on the first start, allow access on
**Private** networks, and make sure the Wi-Fi profile is Private. Or add rules:

```
netsh advfirewall firewall add rule name="LAN chat python" dir=in action=allow protocol=UDP program="C:\path\to\lab3-lan-chat\.venv\Scripts\python.exe"
netsh advfirewall firewall add rule name="LAN chat java" dir=in action=allow protocol=UDP program="C:\Program Files\Java\jdk-17\bin\java.exe"
```

Linux with ufw (replace the subnet with yours):

```bash
sudo ufw allow proto udp from 192.168.1.0/24
```

Linux with firewalld:

```bash
sudo firewall-cmd --zone=trusted --add-source=192.168.1.0/24
```

## Tests

```bash
cd lab3-lan-chat/python
python test_chat.py
```

The tests start peers as subprocesses on this computer, using the loopback
interface for multicast (`--iface 127.0.0.1`; set `LANCHAT_TEST_IFACE` to use
another one). They check that:

- a general message reaches all peers and the author sees it once;
- a message over 500 characters is refused locally;
- a duplicate name is refused, and two peers starting with the same name leave one;
- `/users` lists everyone within 1 s, `/quit` is reported at once;
- a killed peer is reported gone after about 15 s;
- a private message reaches only its receiver with 3 peers on one computer;
- a wrong passphrase makes the receiver drop the private message (`drop: bad tag`);
- the ciphertext on the wire decrypts with the spec parameters (test vector in FORMAT.md);
- random bytes, oversized and malformed datagrams are dropped and the peers keep running;
- if `javac` is installed: Python and Java peers exchange general and private
  messages both ways, Java refuses a taken name, drops a wrong-key message,
  survives garbage and detects quit and timeout.

The whole run takes about 1.5 minutes because of the 15 s timeout tests.

## Demo scenarios for the defense

1. **General channel (Task 1).** Ana and Ion on computer A, Maria on computer B.
   Ana types `hello everyone`: all three show `[general] Ana: hello everyone`,
   Ana exactly once. Type a 501-character line: refused locally.
2. **Who is online (Task 2).** Start Maria last: within a second she prints
   `Online: Ana, Ion`, the others print `* Maria joined the chat`. `/users`
   shows names with endpoints. Start a second `Ana`: it prints
   `Cannot join: the name Ana is already used by ...` and exits. `/quit` Ion:
   others print `* Ion left the chat` at once. Kill a peer (close the terminal
   window): the others print that it left 10-15 s later.
3. **Private messages (Task 3).** Ana types `/msg Ion see you at five`: only Ion
   shows `[private] Ana: see you at five`, even though Maria (or a third peer on
   the same computer) shares the chat port. `/msg Nobody hi` gives an error.
4. **Encryption (Task 4).** Open Wireshark with filter `udp.port == 42424 or
   ip.dst == 239.255.42.99`, or look at the logs: the `pm` datagram has only
   `nonce` and `ct`. Start a peer with another `--pass` and send it a private
   message: it prints `* drop: bad tag ...`, and the sender is told that it
   could not read it.
5. **Robustness.** Send garbage to the chat port, for example from Python:
   `import socket,os; s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); s.sendto(os.urandom(300),("239.255.42.99",42424))`.
   The peers keep working and the logs show `DROP ... drop: not utf-8`.
6. **Bonus.** Run one Python and one Java peer together and repeat scenarios 1-4.
