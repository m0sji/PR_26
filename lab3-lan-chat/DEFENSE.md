# Defense notes

Code references: `chat.py` is `python/chat.py`, `LanChat` is
`java/src/LanChat.java`. Both programs have the same structure and the same
names (Python `snake_case`, Java `camelCase`), so every answer below holds for
both.

## How the program is built

**Constants** are at the top of each file: `DEFAULT_PORT`, `DEFAULT_GROUP`,
`JOIN_WAIT`, `HEARTBEAT_INTERVAL`, `PEER_TIMEOUT`, `MAX_TEXT_CHARS`,
`MAX_DATAGRAM_BYTES`, `MULTICAST_TTL`, `KDF_ITERATIONS`, `KDF_SALT_PREFIX`,
`NONCE_BYTES`, … and `TYPE_FIELDS` (which extra fields each message type has).

**Threads**

| Thread | Function | Job |
|---|---|---|
| main | `main` → `Chat.join` → `Chat.input_loop` | reads the keyboard, runs commands |
| receiver 1 | `Chat.receive_loop(group_sock)` | general channel, hello, heartbeat, bye |
| receiver 2 | `Chat.receive_loop(direct_sock)` | here, taken, pm, pm_err |
| timer | `Chat.timer_loop` | heartbeat every 5 s, removes silent peers every 0.5 s |

Incoming lines are printed at once by the receiver threads through `Chat.say`,
which holds `print_lock`, prints `\r` + the line + a new `> ` prompt.

**Receiving path**: `receive_loop` → `handle_datagram` → `parse_datagram`
(size, UTF-8, JSON, object) → `find_problem` (version, type, fields) → own `id`?
→ `on_<type>` handler. Every handler returns `None` (ok) or a drop reason. One
log line per datagram is written by `DatagramLog.write`: `SEND`, `RECV` or
`DROP … drop: <reason>`. `receive_loop` catches every exception from
`handle_datagram` (Java: `Throwable`), logs it as a drop and goes on, so a
receiver thread never dies.

**Shared state**: `peers` (name → `Peer(id, ip, port, last_seen)`) guarded by
`peers_lock` (Java: `synchronized (peers)`); `joined` / `refused` guarded by
`state_lock`.

## Task 1 – The general channel

**1. Why bind to 0.0.0.0 and not to the IP address or to 127.0.0.1?**
`open_group_socket` binds `("", port)` = `0.0.0.0:port`. A multicast datagram
has the group address (239.255.42.99) as destination, not my IP; on Linux a
socket bound to a specific unicast address does not receive datagrams sent to
the group address (on Windows binding to the IP works for multicast, but the
point stands for broadcast). `127.0.0.1` only receives traffic from the same
computer, so other computers could never reach the peer. `0.0.0.0` also keeps
working when the computer has several network cards or DHCP gives it a new
address. Which card is used for *multicast* is chosen separately, with `--iface`
(`IP_ADD_MEMBERSHIP` and `IP_MULTICAST_IF`).

**2. How can several peers on one computer bind the same port? Who receives a general message?**
Before `bind`, `open_group_socket` sets `SO_REUSEADDR` (and `SO_REUSEPORT` on
Linux/macOS; Windows has no `SO_REUSEPORT`, `SO_REUSEADDR` does the job there).
Without it the second `bind` fails with "address already in use". For a
multicast (or broadcast) datagram the kernel gives a copy to **every** socket
bound to that port that joined the group, so all peers on the computer show the
general message. A *unicast* datagram to the shared port goes to only one of
them, which is why private messages use the direct socket (Task 3).

**3. Your own message comes back to you. How does the chat recognise it?**
`IP_MULTICAST_LOOP = 1` sends a copy back to the sending computer. Every message
carries `id`, a random UUID chosen at start (`self.id = uuid.uuid4().hex`).
`handle_datagram` compares `msg["id"] == self.id`; IP addresses cannot be used,
because peers on the same computer share it. Own datagrams are ignored, except
`msg`: `send_general` prints nothing, and the line is printed only from the
loopback copy (`show_general` in the own-id branch), so the author sees it
exactly once, and sees it only if it really went out on the network.

**4. Why at most 500 characters? What about 100 000 characters?**
One message = one datagram, and a datagram should fit into one Ethernet frame
(MTU 1500 → at most ~1472 bytes of UDP payload; we keep `MAX_DATAGRAM_BYTES =
1400`). 500 Latin characters + the JSON fields take about 600 bytes, so they
fit easily; with 2-byte letters a general message still fits, a private one
(Base64 adds a third) fits up to about 460 characters. In the code:
`text_too_long` refuses longer input locally, `datagram_too_big` refuses a
datagram over 1400 bytes, and receivers drop `text` over 500 characters
(`find_problem`) and datagrams over 1400 bytes (`parse_datagram`).
100 000 characters (≥ 100 000 bytes) are over the UDP maximum of 65 507 bytes:
`sendto` fails with `EMSGSIZE` ("Message too long"). A 60 000-byte datagram
would be sent as ~42 IP fragments; losing any one loses the whole message, and
many firewalls drop fragments.

## Task 2 – Who is online

**1. How does a new peer learn who is online, and how long does it take?**
`join` sends `hello` to the group. Every joined peer handles it in `on_hello`:
it adds the newcomer (`touch_peer`) and answers at once with a unicast `here`
to the newcomer's direct port. The newcomer's `on_here` adds each answer to
`peers`. `join` waits `JOIN_WAIT = 1 s`, then prints `Online: …`. On a LAN the
answers arrive within milliseconds, so the list is complete within 1 s. A peer
whose `here` was lost is still added by its next heartbeat (≤ 5 s).

**2. A process is killed. How and when do the others notice? Why not at once, as with TCP?**
A killed process sends no `bye`. Its heartbeats (`timer_loop`, every 5 s)
stop. Every peer's `timer_loop` calls `remove_silent_peers` every 0.5 s, which
removes peers whose `last_seen` is older than `PEER_TIMEOUT = 15 s` and prints
`* X left the chat`. So it is noticed 10-15.5 s after the kill (the last
heartbeat was 0-5 s before it). UDP has no connection: the kernel keeps no state
about the other side, sends no FIN/RST to anyone when the process dies, and
silence looks the same as "nothing to say" or lost datagrams. TCP notices
because the dying process's kernel closes the connection with FIN/RST. (TCP also
would not notice a computer that lost power without keepalives.)

**3. Two peers start with the same name at the same moment.**
Both send `hello` and both are in their 1-second join window. Each receives the
other's `hello` with its own name and a different `id`, and `on_name_clash`
decides the same way on both sides: the **lower `id`** (string comparison) keeps
the name and also answers `taken`; the higher `id` calls `refuse` and exits with
`Cannot join: another peer is joining as X at the same time`. A peer that is
already joined always answers `taken`. If both `hello` datagrams were lost, both
would join; their heartbeats with my name are ignored by `touch_peer`, but the
others' tables would point to whichever spoke last. Tested in
`test_same_name_at_the_same_time_leaves_one_peer`.

## Task 3 – Private messages

**1. Several peers share the chat port. How does a private message reach the right one?**
Each peer has a second socket, `open_direct_socket`, bound to `0.0.0.0:0`: the
OS picks a free port, different for each peer. Every message carries it in the
`port` field, and `touch_peer` stores (source IP from `recvfrom`, `port`) in the
peer table. `cmd_msg` sends the `pm` from the direct socket to exactly that
endpoint, so only that socket receives it. A unicast datagram to the shared chat
port would reach just one of the sockets, and which one depends on the OS, so
it could be the wrong peer. Tested in
`test_private_message_reaches_only_the_receiver` (3 peers on one computer).

**2. Why not send it to everybody with the receiver's name inside?**
Every peer, and any program listening on the port, would receive it; privacy
would depend on the other programs politely not showing it. It also costs every
peer bandwidth and CPU, and on Wi-Fi multicast is sent at the slowest rate.
Unicast reaches only the receiver's computer and socket.

**3. A private message to a peer that left a second ago?**
If it left with `/quit`, `on_bye` already removed it: `cmd_msg` prints
`X is not online`. If it was killed, it stays in the table up to 15 s: `sendto`
succeeds, the datagram reaches its computer, no socket has that port, the kernel
drops it (and may send back an ICMP "port unreachable", which we ignore; on
Windows it may surface as an error on the next `recvfrom`, caught in
`receive_loop`). The message is lost silently; the sender's screen still shows
`[private to X]`.

**4. UDP can lose a private message. How could the sender know?**
With acknowledgements: give every `pm` a message number; the receiver answers
with an `ack` carrying that number; the sender keeps unacknowledged messages
with a timer and retransmits after e.g. 1 s, up to 3 times, then prints
`* X did not receive your message`. Because an `ack` can also be lost, the
receiver must remember recent numbers per sender to drop duplicates. The chat
does not do this; the only answer to a `pm` is `pm_err` when it cannot be
decrypted.

## Task 4 – Secure private messages

**1. Why a key-derivation function instead of the bytes of the passphrase?**
AES-256 needs exactly 32 uniformly random bytes; a passphrase has any length
and few possibilities per byte (letters only). `derive_key` uses
PBKDF2-HMAC-SHA256 with 200 000 iterations: it turns any passphrase into 32
random-looking bytes, and makes every guess 200 000 HMACs expensive, which slows
dictionary and brute-force attacks. The salt (`lan-chat-v1|<port>`) makes
precomputed tables useless and gives different chats different keys. The key is
derived once in `Chat.__init__`.

**2. Which algorithm? Why must the nonce never repeat? Where do yours come from?**
AES-256-GCM (`AESGCM` in Python, `AES/GCM/NoPadding` with a 128-bit tag in
Java). GCM is counter mode: the keystream is AES(key, nonce‖counter) and
ciphertext = plaintext XOR keystream. The same nonce twice gives the same
keystream, so C1 XOR C2 = P1 XOR P2, which leaks both texts, and it also leaks
the authentication key, so tags can be forged. `encrypt_private` takes a fresh
12-byte nonce from `os.urandom` (Java: `SecureRandom`) for every message and
sends it in the `nonce` field. With 96 random bits a repeat is negligible for
fewer than 2^32 messages per key.

**3. Who can read a private message between Ana and Ion? What would make it only them?**
Every member of the chat: they all have the passphrase, so they all derive the
same key, and anyone who captures the datagram (Wireshark on the same Wi-Fi, a
mirrored switch port) can decrypt it. The encryption protects only against
outsiders. For Ana and Ion only, each pair needs its own key: each peer makes a
key pair (e.g. X25519), they exchange public keys and compute a shared secret
with Diffie-Hellman, which nobody else can compute. The public keys must be
checked (fingerprints compared in person, or signatures), otherwise another
member could sit in the middle. This is what Signal and TLS do.

**4. Can someone without the passphrase change an encrypted message unnoticed?**
No. GCM computes a 128-bit authentication tag over the ciphertext and the AAD
(`private_aad`: `sender|receiver`). Any changed bit, a cut message, or a message
re-labelled as coming from someone else or sent to someone else fails the check
in `decrypt_private` (`InvalidTag` / `AEADBadTagException`); `on_pm` drops it,
logs `drop: bad tag` and answers `pm_err`. Not covered: replaying an old,
unchanged datagram (it would be shown again; a message counter would fix it),
and the general channel, which is not authenticated at all.

## Control questions

The assignment PDF has six control questions; all are answered below.

**1. Which promises of TCP does UDP not make? Which did the chat rebuild?**
TCP gives: a connection with a handshake, delivery with acknowledgements and
retransmission, order, no duplicates, flow and congestion control, and notice
when the other side closes. UDP gives none of these, only message boundaries and
a checksum. The chat rebuilt: *knowing who is there*: `hello`/`here` instead of
the handshake, heartbeats + 15 s timeout + `bye` instead of connection state and
FIN; and *integrity against tampering* for private messages (GCM tag, stronger
than TCP's checksum). It does without retransmission, ordering, duplicate
detection and flow/congestion control: chat lines are short and independent,
losses on a LAN are rare, and a lost line is acceptable.

**2. Why is one sendto one recvfrom with UDP, but not with TCP? Why no delimiter or length prefix?**
UDP keeps message boundaries: one `sendto` makes one datagram, and one
`recvfrom` returns exactly one whole datagram (or nothing). TCP is a byte
stream: the kernel may split one `send` into several segments or merge several
into one, so the receiver must find the boundaries itself (Lab 2 used `\n`).
The chat puts one JSON object in one datagram (`build` + `send`) and reads with
`recvfrom(RECV_BUFFER = 65535)`, larger than any datagram, so it never sees
half a message and needs no framing.

**3. How big can a UDP datagram be? Why stay below ~1400 bytes?**
The length field is 16 bits: at most 65 535 bytes for the UDP header + data,
and IPv4's own 65 535 limit leaves 65 507 bytes of data. A real network carries
frames of at most the MTU, 1500 bytes on Ethernet/Wi-Fi, so 1472 bytes of UDP
data; VPNs, PPPoE and tunnels lower it further. Bigger datagrams are split into
IP fragments: losing one fragment loses the whole datagram, some firewalls and
NATs drop fragments, and reassembly costs memory. Staying below
`MAX_DATAGRAM_BYTES = 1400` leaves room for extra headers and avoids
fragmentation.

**4. Broadcast vs multicast. Which does the chat use, and what would change with the other?**
Broadcast (255.255.255.255, or the subnet broadcast such as 192.168.1.255) goes
to *every* host of the subnet; each host's kernel must process it even if it
does not run the chat; it never leaves the subnet; IPv6 has none. Multicast goes
to a group address (224.0.0.0/4); only hosts that joined (IGMP) take it, switches
with IGMP snooping forward it only to members, it can cross routers if the TTL
allows. The chat uses **multicast** to `239.255.42.99` (administratively scoped
range), TTL 1. With broadcast, `open_group_socket` would drop
`IP_ADD_MEMBERSHIP`, `IP_MULTICAST_LOOP`, `IP_MULTICAST_TTL` and
`IP_MULTICAST_IF`, set `SO_BROADCAST = 1` (otherwise `sendto` fails with
"permission denied"), and `send_group` would send to `255.255.255.255:port`
(or the subnet broadcast, which picks the network card on a computer with
several). The sender usually receives its own copy too, so the `id` check stays.
Every computer on the subnet would get the chat traffic.

**5. How many sockets? Bound to which address and port, and why?**
Two per peer.
- Group socket (`open_group_socket`, Java `openGroupSocket` →
  `MulticastSocket`): `0.0.0.0:<chat port>`, `SO_REUSEADDR`/`SO_REUSEPORT`,
  joined to the group. All peers share this port so one datagram to the group
  reaches all of them; it receives `hello`, `heartbeat`, `bye`, `msg` and sends
  them.
- Direct socket (`open_direct_socket`, Java `new DatagramSocket(0)`):
  `0.0.0.0:0`, an ephemeral port unique to the peer. It sends and receives all
  unicast: `here`, `taken`, `pm`, `pm_err`, because unicast to the shared port
  would reach only one of the sockets.
Both use `0.0.0.0` so they receive on every network card (see Task 1, Q1).

**6. What does the UDP checksum protect against? Why is it not enough against an attacker?**
It is a 16-bit ones' complement sum over the UDP header, the data and a
pseudo-header (source and destination IP, protocol, length). It catches
accidental damage: flipped bits on the wire or in a router, and datagrams
delivered to the wrong address. It has no secret: anyone who changes a datagram
just recomputes it (and in IPv4 it can even be set to 0 = "no checksum").
Protection against deliberate changes needs a keyed MAC, like the GCM tag of
our private messages. The general channel has none, so anyone on the network
can send `msg` datagrams claiming to be "Ana".

## How to make common changes

Make each change in both programs if the Java peer must stay compatible, and
update FORMAT.md if it changes what goes on the wire.

**Add a command** (example: `/time` shows the local time)

Python (`chat.py`): add a method to `Chat` and register it in `COMMANDS`.
The method gets the text after the command and returns `True` to keep running
(`False` quits).

```python
    def cmd_time(self, rest):
        self.say("* " + time.strftime("%H:%M:%S"))
        return True

COMMANDS = {
    ...
    "/time": Chat.cmd_time,
}
```

Java (`LanChat.java`): add the method and one line in the constructor.

```java
    boolean cmdTime(String rest) {
        say("* " + java.time.LocalTime.now().withNano(0));
        return true;
    }
    // in the constructor, next to the other commands:
    commands.put("/time", LanChat::cmdTime);
```

Mention it in `cmd_help` / `cmdHelp`. A command that sends something uses
`send_group(kind, field=value)` or `send_direct(kind, (ip, port), …)`.

**Add a message type** (example: `ping`): add `"ping": {}` to `TYPE_FIELDS`
(Java: `"ping", new String[] {}`), write `on_ping(self, msg, ip)` returning
`None` or a drop reason (Java: `onPing` + `handlers.put("ping", this::onPing)`).
`handle_datagram` finds the Python handler by name (`"on_" + type`).

**Change a time limit**: `HEARTBEAT_INTERVAL = 5.0`, `PEER_TIMEOUT = 15.0`,
`JOIN_WAIT = 1.0` in seconds (Java: `HEARTBEAT_INTERVAL_MS`,
`PEER_TIMEOUT_MS`, `JOIN_WAIT_MS` in milliseconds). Keep the timeout at least
2-3 heartbeats, so one lost heartbeat does not remove a peer. A peer is removed
between `PEER_TIMEOUT - HEARTBEAT_INTERVAL` and `PEER_TIMEOUT + TIMER_TICK`
seconds after it dies.

**Change the maximum length**: `MAX_TEXT_CHARS = 500` (both programs, because
the receiver also checks it in `find_problem` / `findProblem` and
`decrypt_private`). A general message reaches `MAX_DATAGRAM_BYTES = 1400` at
about 1300 Latin characters, a private one at about 930 (Base64), after which
`datagram_too_big` refuses it;
raise that too only if you accept IP fragmentation.

**Other settings**: default port and group (`DEFAULT_PORT`, `DEFAULT_GROUP`),
TTL (`MULTICAST_TTL`), allowed names (`NAME_PATTERN`), KDF iterations
(`KDF_ITERATIONS`; all peers must use the same value or private messages fail
with `bad tag`), log folder (`LOG_DIR`), prompt (`PROMPT`).
