# LAN chat datagram format, version 1

This file is the full contract between peers. A program that follows it can chat
with the Python (`python/chat.py`) and Java (`java/src/LanChat.java`) peers in the
same session, including encrypted private messages.

## Transport

| Item | Value |
|---|---|
| Protocol | UDP over IPv4 |
| General channel | multicast group `239.255.42.99` (configurable with `--group`) |
| Group port | `42424` by default (`--port`), the same for every peer of a session |
| Multicast TTL | 1 (stays inside the local network) |
| Multicast loopback | on (peers on the same computer hear each other, and a sender hears itself) |
| Max datagram | 1400 bytes after encoding |

Every peer opens two sockets:

1. **Group socket**: bound to `0.0.0.0:<group port>` with `SO_REUSEADDR` (and
   `SO_REUSEPORT` where the OS has it), joined to the multicast group. Receives
   all group traffic. Group messages are sent from it to `<group>:<group port>`.
2. **Direct socket**: bound to `0.0.0.0:0`, so the OS picks a free port that is
   unique per peer. Every unicast datagram (replies to `hello`, private
   messages, `pm_err`) is sent from it and to the other peer's direct socket.

A unicast datagram sent to a port that several sockets share reaches only one of
them, which is why unicast never goes to the group port.

**Peer endpoint** = the source IP address seen by `recvfrom` + the `port` field of
the message (the sender's direct port). The source port of the datagram is not
used.

## Encoding

- One message per datagram.
- The payload is a JSON object encoded as UTF-8, without a BOM. Any whitespace
  layout is accepted; peers send compact JSON.
- Unknown extra fields are ignored, so later versions can add fields.

## Common fields (in every message)

| Field | JSON type | Rule |
|---|---|---|
| `v` | integer | must be `1` |
| `type` | string | one of the types below |
| `id` | string | 32 lowercase hex characters, random per run (a UUID4 without dashes) |
| `name` | string | sender's nickname, regex `^[A-Za-z0-9_-]{1,20}$` |
| `port` | integer | sender's direct port, 1..65535 |

## Message types

| `type` | Sent to | Extra fields | Meaning |
|---|---|---|---|
| `hello` | group | none | "I want to join with this name" |
| `here` | unicast, to the `hello` sender | none | "I am online", reply to a `hello` |
| `taken` | unicast, to the `hello` sender | none | "this name is mine", reply to a `hello` with the replier's own name |
| `heartbeat` | group | none | "still here", every 5 s |
| `bye` | group | none | "I am leaving" |
| `msg` | group | `text` | general channel message |
| `pm` | unicast, to the receiver | `to`, `nonce`, `ct` | encrypted private message |
| `pm_err` | unicast, to the `pm` sender | `to`, `reason` | "I could not decrypt your private message" (optional) |

Extra field rules:

| Field | Rule |
|---|---|
| `text` | string, 1..500 characters (Unicode code points) |
| `to` | string, receiver's name, same regex as `name` |
| `nonce` | string, standard Base64 with padding, decodes to exactly 12 bytes |
| `ct` | string, standard Base64 with padding, decodes to ciphertext + 16-byte tag |
| `reason` | string, at most 100 characters |

Examples:

```json
{"v":1,"type":"hello","id":"3f2c9a8e0b6d4c1e9f7a5b3c2d1e0f9a","name":"Ana","port":51234}
{"v":1,"type":"msg","id":"3f2c9a8e0b6d4c1e9f7a5b3c2d1e0f9a","name":"Ana","port":51234,"text":"hello"}
{"v":1,"type":"pm","id":"3f2c9a8e0b6d4c1e9f7a5b3c2d1e0f9a","name":"Ana","port":51234,"to":"Ion","nonce":"AAECAwQFBgcICQoL","ct":"bbNN1/vIbxEo8XfSlH1mB1uVeJBS5CnPOteRXmz8xw=="}
{"v":1,"type":"pm_err","id":"9b8a7c6d5e4f30211203f4e5d6c7b8a9","name":"Ion","port":50110,"to":"Ana","reason":"bad tag"}
```

## Receiving rules

A datagram is **dropped** (and logged) when any of these is true:

- it is longer than 1400 bytes;
- it is not valid UTF-8;
- it is not valid JSON, or the JSON value is not an object;
- `v` is not the integer 1;
- `type` is unknown;
- a required field is missing or has the wrong JSON type or format;
- `text` is empty or longer than 500 characters;
- a `pm` or `pm_err` has a `to` that is not the receiver's name;
- a `pm` has bad Base64, a nonce that is not 12 bytes, or fails GCM authentication.

A datagram whose `id` equals the receiver's own `id` is its own loopback copy and
is ignored, except `msg`: the author prints its own general message from that
loopback copy, so it appears exactly once. Peers never compare IP addresses to
recognise themselves.

## Joining and the name check

1. Send `hello` to the group.
2. For 1 second, collect `here` and `taken` replies on the direct socket.
3. If a `taken` arrives, print an error and exit without joining.
4. If during that second a `hello` arrives with the same name but another `id`
   (two peers starting at the same time), the peer with the **lower `id`**
   (plain string comparison of the hex strings) keeps the name and answers the
   other with `taken`; the peer with the higher `id` exits.
5. Otherwise the peer has joined and starts sending heartbeats.

A joined peer that receives a `hello`:

- with its own name and another `id`: replies `taken`;
- with any other name: adds the sender to its peer table and replies `here`.

## Peer table and timing

| Item | Value |
|---|---|
| Join window | 1 s |
| Heartbeat interval | 5 s |
| Peer timeout | 15 s without any datagram from that peer |

Any valid `hello`, `here`, `heartbeat`, `msg`, `pm` or `pm_err` from another peer
updates that peer's entry (`id`, IP, direct port, last seen time). A `hello` does
not replace an entry that belongs to a different `id`: the owner of the name
answers it with `taken`. A `bye` removes the entry at once. Entries not refreshed
for 15 s are removed and reported as having left.

## Private message encryption

| Item | Value |
|---|---|
| KDF | PBKDF2-HMAC-SHA256 |
| Password | the passphrase (`--pass`), UTF-8 |
| Salt | ASCII `lan-chat-v1|` followed by the group port in decimal, e.g. `lan-chat-v1|42424` |
| Iterations | 200000 |
| Key length | 32 bytes (AES-256) |
| Cipher | AES-256-GCM (`AES/GCM/NoPadding` in Java) |
| Nonce | 12 random bytes, new for every message |
| Tag | 128 bits, appended to the ciphertext (`ct` = ciphertext + tag) |
| AAD | UTF-8 of `<sender name>|<receiver name>`, e.g. `Ana|Ion` |
| Plaintext | the message text, UTF-8 |

The key is derived once at start. All peers of a session must use the same
passphrase and group port. The general channel is not encrypted.

When a `pm` fails authentication, the receiver drops it, logs `drop: bad tag` and
may answer the sender with a `pm_err` whose `reason` is `bad tag`.

### Test vector

- Passphrase `secret`, group port `42424`:
  key = `ecff39ffe950490d48dbe3bc6abbbcc7932bf1a4275711421f0f2d3ca0ac00f6`
- Sender `Ana`, receiver `Ion`, nonce bytes `00 01 02 ... 0b`, text `see you at five`:
  `nonce` = `AAECAwQFBgcICQoL`,
  `ct` = `bbNN1/vIbxEo8XfSlH1mB1uVeJBS5CnPOteRXmz8xw==`

## Size limit for the sender

Text is limited to 500 characters. The whole encoded datagram must also fit in
1400 bytes. With non-Latin text (2-4 bytes per character in UTF-8), and with the
Base64 overhead of private messages, a message under 500 characters can still be
too large; the sender then refuses it locally.
