# Lab 4: A Message Broker

Publishers send messages to a topic; the broker gives each one an id and the time, keeps it on disk,
puts it in a queue and delivers it in the background to every subscriber of that topic.

- **Part 1 (HTTP):** `HttpListener` broker, `HttpClient` publisher and subscriber, JSON.
- **Part 2 (gRPC):** the same broker on `Grpc.AspNetCore`, clients on `Grpc.Net.Client`, one shared `protos/broker.proto`.

Both brokers use the same class library, `src/Broker.Core` (topics, ids, storage, tokens, delivery, log):
only the way the programs talk changes. The API is in [API.md](API.md); how each task works, and where, is in [DEFENSE.md](DEFENSE.md).

```
lab4-message-broker/
  Lab4.sln
  protos/broker.proto            the gRPC contract, shared by every gRPC program
  tokens.example.json            copy it to tokens.json
  src/Broker.Core/               Message, Rules, TopicStore, Delivery, Subscriber, Tokens, BrokerLog
  src/HttpBroker/  src/HttpPublisher/  src/HttpSubscriber/
  src/GrpcBroker/  src/GrpcPublisher/  src/GrpcSubscriber/
  tests/Broker.Tests/            xUnit: Core unit tests + both brokers started in the test process
```

## Build and test

Needs the .NET 10 SDK (Linux, Windows or macOS). From `lab4-message-broker/`:

```bash
dotnet build -warnaserror
```

```bash
dotnet test
```

## Tokens

Only known publishers can publish (Task 3). The broker reads `tokens.json`, next to where it starts:

```json
[ { "token": "80b7f98d052305a0", "name": "teacher", "topics": [ "grades", "news" ] } ]
```

`tokens.json` is not committed. Start from the example, or let the broker make a random token and add it to the file:

```bash
cp tokens.example.json tokens.json
```

```bash
dotnet run --project src/HttpBroker -- --new-token ana news,grades
```

It prints `new token for ana (news,grades): 5f0c...`. Give each person their own token. Restart the broker after adding one.
The gRPC broker has the same `--new-token` option and reads the same file.

## Run Part 1 (HTTP)

Each program in its own terminal, from `lab4-message-broker/`.

```bash
dotnet run --project src/HttpBroker -- --port 8080 --data data --tokens tokens.json
```

It prints its addresses (`http://192.168.1.20:8080`), the publishers from `tokens.json` and the topics on disk.
The log goes to the window and to `logs/broker.log`; the topics to `data/<topic>.json`.

```bash
dotnet run --project src/HttpSubscriber -- --broker http://192.168.1.20:8080 --topic grades
```

```bash
dotnet run --project src/HttpPublisher -- --broker http://192.168.1.20:8080 --topic grades --name teacher
```

The publisher asks `Token: ` (or takes `--token 80b7f98d052305a0`), then publishes every line you type and prints
`-> 202 id 17`. The subscriber prints `[grades] teacher: Lab 3 grades are online`.
Ctrl+C stops the broker and the subscriber; Ctrl+D (Linux) or Ctrl+Z then Enter (Windows) ends the publisher.

## Run Part 2 (gRPC)

The same options, port 50051:

```bash
dotnet run --project src/GrpcBroker -- --port 50051 --data data --tokens tokens.json
```

```bash
dotnet run --project src/GrpcSubscriber -- --broker http://192.168.1.20:50051 --topic grades
```

```bash
dotnet run --project src/GrpcPublisher -- --broker http://192.168.1.20:50051 --topic grades --name teacher
```

The gRPC publisher prints `-> OK id 17`, or the status code and detail, for example `-> PermissionDenied ana may not publish to grades`.

Both brokers can share `data/`, but not at the same time: run one of them at a time on the same folder.

## On Windows

- The commands are the same in PowerShell; use `copy tokens.example.json tokens.json`.
- `HttpListener` listens on `http://+:8080/`, every address of the computer. Windows lets only an administrator do that.
  Either start the HTTP broker from a terminal opened with *Run as administrator*, or allow it once, as administrator:

  ```powershell
  netsh http add urlacl url=http://+:8080/ user=Everyone
  ```

  The publishers, the subscribers and the gRPC broker need nothing of this.
- In Windows PowerShell 5, `curl` is another command; type `curl.exe`.

## Firewall

Only the computer that runs the broker must accept connections, on 8080 (HTTP) or 50051 (gRPC).

Linux with ufw:

```bash
sudo ufw allow 8080/tcp
```

```bash
sudo ufw allow 50051/tcp
```

Windows: when the broker starts, Windows may ask whether to allow `dotnet`; choose *Private networks*. Or, as administrator:

```powershell
New-NetFirewallRule -DisplayName "Lab 4 broker" -Direction Inbound -Protocol TCP -LocalPort 8080,50051 -Action Allow
```

Both computers must be on the same network, and the Wi-Fi must not isolate clients (most guest networks do).
Check with `ping 192.168.1.20` from the other computer.

## Two-computer demo

Linux (A, 192.168.1.20 in the examples) runs the broker; Windows (B) joins as a second publisher and subscriber.
Replace the address with the one the broker prints.

**On A**, once:

```bash
cd lab4-message-broker
cp tokens.example.json tokens.json
dotnet run --project src/HttpBroker -- --new-token friend grades
sudo ufw allow 8080/tcp
```

Send the printed token to your friend.

**Task 1: publish and deliver.** On A, three terminals:

```bash
dotnet run --project src/HttpBroker -- --port 8080
```

```bash
dotnet run --project src/HttpSubscriber -- --broker http://192.168.1.20:8080 --topic grades
```

```bash
dotnet run --project src/HttpPublisher -- --broker http://192.168.1.20:8080 --topic grades --name teacher --token 80b7f98d052305a0
```

On B, two PowerShell windows in `lab4-message-broker`:

```powershell
dotnet run --project src/HttpSubscriber -- --broker http://192.168.1.20:8080 --topic grades
```

```powershell
dotnet run --project src/HttpPublisher -- --broker http://192.168.1.20:8080 --topic grades --name friend
```

Type on both publishers, also at the same moment: both subscribers show every message, in the same order,
and the ids printed by the two publishers never repeat. The broker window logs each request and each delivery.
Close one subscriber with Ctrl+C: the other one keeps getting messages, and the broker logs the closed one as `gone` or `stream closed`.
`curl http://192.168.1.20:8080/topics` shows the sizes.

**Task 2: restarts.** Press Ctrl+C in the broker window (or kill it), and start it again.
The subscribers print `again in 2 s` and reconnect by themselves; the broker prints the topics it loaded,
and the next message gets the next id. Messages typed while the broker was down get an error on the
publisher and are not sent again: POST is not idempotent.

**Task 3: strangers.** On B start a publisher with a wrong token: `-> 401 Unauthorized`.
Start one with `--topic news` and the friend token: `-> 403 Forbidden`. With `curl -v` (see API.md) you see
`WWW-Authenticate: Bearer`. Type `--name teacher` with the friend token: the subscribers still show `friend`,
because the broker takes the name from the token.

**Part 2** is the same demo with `src/Grpc*`, port 50051 and `sudo ufw allow 50051/tcp`;
the errors are `Unauthenticated` and `PermissionDenied`.
