# Defense notes

Where each task lives, why it is built that way, the questions to expect, and how to make the usual live changes.
Paths are from `lab4-message-broker/`; line numbers are those at the time of writing.

## The big picture

```
HttpPublisher ──POST──▶ HttpBrokerServer ─┐                       ┌─▶ HttpSubscriberStream ──▶ HttpSubscriber
                                         ├─▶ TopicStore.Publish ─▶ Delivery queue ─▶ consumer ─▶ Subscriber channels
GrpcPublisher ──Publish▶ BrokerService ──┘   (id, time, disk)     (Channel<Message>)            └─▶ GrpcSubscriberStream ──▶ GrpcSubscriber
```

`src/Broker.Core` is the broker: `BrokerState` builds the four parts, `BrokerLog`, `Delivery`, `TopicStore` and `Tokens`,
and both brokers use it unchanged. `HttpBroker` and `GrpcBroker` only translate requests into calls on it, and
`ISubscriberStream` is the one thing each protocol implements: how to open a stream, write a message, and keep it alive.
That is "the architecture stays" of Part 2.

| File | What it does |
|---|---|
| `Broker.Core/Message.cs` | `Message(Id, Topic, Sender, Body, Time)` and `TopicSize(Topic, Size)` |
| `Broker.Core/Rules.cs` | topic regex, body limit (1000) |
| `Broker.Core/TopicStore.cs` | the topics in memory, ids, the lock, saving and loading |
| `Broker.Core/Delivery.cs` | the queue, the consumer, the subscriber writer loop, keep-alive |
| `Broker.Core/Subscriber.cs` | one subscriber: its bounded channel (1000) and the first id it may get |
| `Broker.Core/Tokens.cs` | reads `tokens.json`, checks `Authorization`, makes new tokens |
| `Broker.Core/BrokerLog.cs` | one line to the window and to `logs/broker.log`, under a lock |
| `HttpBroker/HttpBrokerServer.cs` | `HttpListener`, routing, every HTTP status code |
| `HttpBroker/HttpSubscriberStream.cs` | NDJSON lines on a chunked answer |
| `GrpcBroker/BrokerService.cs` | the three RPCs, every gRPC status code |
| `GrpcBroker/GrpcSubscriberStream.cs` | writes to `IServerStreamWriter`, `ToProto` |
| `GrpcBroker/GrpcBrokerHost.cs` | Kestrel on HTTP/2 without TLS, 16 KB limit, pings |

## Part 1, Task 1: publish and deliver

**Many clients at once.** `HttpBrokerServer.AcceptLoopAsync` (`HttpBroker/HttpBrokerServer.cs:37`) waits for a request with
`GetContextAsync` and hands it to `Task.Run(() => HandleAsync(context))` (line 54), so the loop goes straight back to
waiting while that request runs on the thread pool. A subscriber's answer can stay open for hours without blocking anybody.

**Routing** (line 68) splits the path into parts, like the StudentsServer of Lecture 7, and a `switch` with list patterns
says which method each known path allows: unknown path → 404, known path with another method → 405 + `Allow`.

**Publish** (`PublishAsync`, line 109) validates, then calls `TopicStore.Publish` (`Broker.Core/TopicStore.cs:22`). Inside
one `lock` it takes the next id (last id + 1), the time, adds the message, saves the file, and calls `Delivery.Enqueue`.
Because the id, the save and the enqueue happen under the same lock, two publishers can never get the same id, and the
queue holds the messages in id order. The request then gets `202` at once: it never waits for a subscriber.

**Producer/consumer (Lecture 3).** The queue is a `Channel<Message>` (`Delivery.cs:10`). Requests are the producers
(`Enqueue`). One consumer, `Delivery.RunAsync` (line 37), started by `BrokerState.StartDelivery`, reads the queue in order
and `Dispatch` (line 49) copies each message into the channel of every subscriber of its topic.

**One writer per subscriber.** Each `Subscriber` has its own bounded channel of 1000 (`Subscriber.cs:22`), and the request that
opened the stream runs `Delivery.ServeAsync` (line 65): it reads that channel and writes to that subscriber only. So a slow
or dead subscriber blocks only its own writer. The consumer never awaits a network write; it uses `TryWrite`, and if a
subscriber already has 1000 messages waiting it is dropped (`too slow, dropped`) instead of slowing everybody.

**A subscriber that is gone** makes `WriteAsync` throw; `TryDeliverAsync` (line 93) logs `gone` and `ServeAsync` removes it
in `finally` (`Remove`, line 125). The subscribers are in a `ConcurrentDictionary<topic, ConcurrentDictionary<id, Subscriber>>`
(line 11) because requests add and remove them while the consumer reads them.

**Keep-alive.** With no message for 15 s (`Delivery.KeepAliveInterval`, line 8), `WaitForMessagesAsync` (line 108) calls
`KeepAliveAsync`, which for HTTP writes an empty line. A dead TCP connection is only noticed when you write to it,
so this is how the broker finds dead subscribers that never get a message.

**Only newer messages.** `TopicStore.Subscribe` (line 47) registers the subscriber under the same lock as publishing and
records `FirstId = last id + 1`; `Dispatch` skips anything older that might still be in the queue.

**The stream** (`StreamAsync`, line 152): `200`, `application/x-ndjson`, `SendChunked = true` because the length is not
known; `HttpSubscriberStream` writes one JSON line per message and flushes after each one, or it would sit in a buffer.
`OpenAsync` writes one empty line at once so the headers leave right away and the client knows it is subscribed.

**Errors.** Every request is inside `try/catch` in `HandleAsync`: any exception becomes a logged `500`, and the broker goes on.

**Clients (Lecture 8).** One `HttpClient` per program.
- `HttpPublisher/Program.cs`: `Timeout = 10 s`; a status code is printed with its error body; `TaskCanceledException` is
  the timeout; `HttpRequestException` is "nobody there". It never repeats a POST: POST is not idempotent, and if only
  the answer was lost a retry would publish the message twice.
- `HttpSubscriber/Program.cs`: `Timeout = Infinite` (the answer never ends), `ResponseHeadersRead` so `GetAsync` returns
  after the headers instead of waiting for a body that never ends, `ReadLineAsync` line by line, empty lines skipped.
  On any failure it waits 2 s and subscribes again: GET is safe to repeat. Ctrl+C cancels a `CancellationToken`.

### Likely questions

- *Why 202 and not 201?* The message is accepted and queued, but not yet delivered; 202 says "accepted for processing".
- *Why a queue at all, why not write to the subscribers in the POST?* Then the publisher would wait for the slowest
  subscriber, and a dead one would hang the publish. The queue decouples them.
- *Why one lock and not a `ConcurrentDictionary` for the topics?* Three things must happen together: next id, save, enqueue.
  `Interlocked.Increment` alone would give unique ids, but two messages could be saved or queued in the wrong order.
- *What if the consumer throws?* It does no I/O; `TryWrite` does not throw. The writes that can fail are in `ServeAsync`,
  one per subscriber, each in a `try`.
- *Is `BrokerLog` thread-safe?* Yes, `lock (_lock)` around both writes, so lines never mix.
- *How do you show two publishers never share an id?* The test `TwoPublishersAtOnceLoseNothingAndShareNoIds` sends
  2 × 200 at once with `Task.WhenAll` and checks the ids are exactly 1..400; the subscriber gets them in order.

## Part 1, Task 2: restarts

`TopicStore.Save` (`TopicStore.cs:71`) writes the whole topic to `data/<topic>.json.tmp`, calls `Flush(true)` so the bytes
are on the disk and not in the OS cache, and then `File.Move(tmp, path, overwrite: true)`. A rename inside one folder is
atomic: whoever reads `grades.json` sees the old file or the new one, never half of one. If the broker dies while
writing, only the `.tmp` is broken, and `Load` (line 83) deletes leftover `.tmp` files at start and reads every `*.json`.
The next id is `last id + 1` (`LastId`, line 59), so the ids go on. If the save throws (disk full), the message is taken
out of memory again, so memory and disk agree, and the request gets 500.

- *Why save under the lock?* Two saves of the same topic at once would race for the same `.tmp` file.
- *Why rewrite the whole file each time?* It is the simplest way to be atomic. With many messages you would append to a log
  file instead; for a lab it is fine (400 messages are saved in well under a second in the tests).
- *What is lost if the broker is killed?* A message that got its 202 is on disk. Messages in a subscriber's buffer that were not
  written yet are not re-sent: the subscriber reconnects and gets only new messages, as the API says.

## Part 1, Task 3: strangers

`tokens.json` is read once at start by `Tokens.Load` (`Broker.Core/Tokens.cs:32`) into a dictionary token → entry.
`Tokens.Check` (line 39) gives `NoToken` (no header or not `Bearer `), `UnknownToken`, `TopicNotAllowed` or `Allowed` with the name.
`HttpBrokerServer.PublishAsync` (line 117) turns that into 401 + `WWW-Authenticate: Bearer`, or 403. The stored
sender is `access.Name`, not the JSON `sender`, so nobody can sign as somebody else.
`--new-token NAME topics` (`Startup.TryNewToken`) makes 8 random bytes with `RandomNumberGenerator` (a token can be stolen,
not guessed) and adds the entry to the file. Subscribing and `GET /topics` stay open.

- *401 or 403?* 401: "who are you?" (no token, unknown token). 403: "I know who you are, and the answer is no".
- *Why `WWW-Authenticate`?* HTTP requires it with 401: it tells the client which scheme to use.
- *Is the token safe?* On plain HTTP anybody on the network can read it; HTTPS (Lecture 8) would hide the headers.

## Part 2: gRPC, Tasks 1 to 3

The same `BrokerState`. `GrpcBrokerHost.Build` (`GrpcBroker/GrpcBrokerHost.cs:12`) starts Kestrel on HTTP/2 without TLS,
limits a request to 16 KB, turns on HTTP/2 pings every 15 s (they find dead subscribers, like the empty lines of Part 1),
registers `BrokerState` as a singleton and maps `BrokerService`.

- **Task 1.** `BrokerService.Publish` (`GrpcBroker/BrokerService.cs:23`) calls the same `TopicStore.Publish` and returns
  `PublishReply {id, time}` at once. `Subscribe` (line 42) calls the same `TopicStore.Subscribe` and the same
  `Delivery.ServeAsync`, with a `GrpcSubscriberStream`: `OpenAsync` sends the response headers, `WriteAsync` writes to
  the `IServerStreamWriter`. It ends when `context.CancellationToken` fires (the client left) or the broker stops.
  `ListTopics` maps `TopicSize` to `TopicInfo`.
- **Task 2.** Nothing new: `TopicStore` saves and loads; the broker only passes `--data`.
- **Task 3.** The token comes from the metadata `authorization` (line 29), checked by the same `Tokens.Check`;
  errors are `throw new RpcException(new Status(StatusCode.Unauthenticated / PermissionDenied, ...))`, built in `Fail`
  (line 63), which also logs. Bad input is `InvalidArgument`.
- **Clients.** `GrpcPublisher` sends the metadata and a 10 s deadline, and prints `StatusCode` + `Detail` from the
  `RpcException`. `GrpcSubscriber` reads `call.ResponseStream.ReadAllAsync` and reconnects every 2 s, like Part 1.

### Likely questions

- *What is generated?* From `protos/broker.proto`, `Grpc.Tools` makes the message classes (`Message`, `PublishRequest`, ...),
  `Broker.BrokerBase` in the broker and `Broker.BrokerClient` in the clients, into `obj/`, at every build.
- *Why HTTP/2?* gRPC needs HTTP/2 frames and trailers (the status code travels in the trailers, after the stream).
- *Where is 404/405?* There is no path to get wrong: the client calls a generated method.
- *Why `MapToIPv4()` in `ClientOf`?* Kestrel listens on IPv6 and IPv4 at once and shows IPv4 clients as `::ffff:1.2.3.4`.

## Live changes

| Change | Where |
|---|---|
| A time limit of the publisher | `TimeoutSeconds` in `HttpPublisher/Program.cs:6` or `GrpcPublisher/Program.cs:6` |
| Reconnect interval of the subscriber | `RetrySeconds` in `HttpSubscriber/Program.cs:4` or `GrpcSubscriber/Program.cs:6` |
| Keep-alive interval (empty lines) | `Delivery.KeepAliveInterval`, `Broker.Core/Delivery.cs:8` |
| HTTP/2 ping interval of the gRPC broker | `PingDelay`, `PingTimeout` in `GrpcBroker/GrpcBrokerHost.cs:9` |
| Longest body | `Rules.MaxBodyLength`, `Broker.Core/Rules.cs:7` |
| Allowed topic names | the regex in `Rules.cs` (`GeneratedRegex`) |
| Largest request | `MaxRequestBytes` in `HttpBrokerServer.cs:10`; `MaxMessageBytes` in `GrpcBrokerHost.cs:8` |
| Messages a slow subscriber may have waiting | `Subscriber.BufferSize`, `Broker.Core/Subscriber.cs:7` |
| Default ports, data folder, tokens file, log folder | the constants at the top of `HttpBroker/Program.cs`, `GrpcBroker/Program.cs` |
| Log line format, time format | `BrokerLog.TimeFormat`; the text of each line is where it is written (`Log.Write(...)`) |
| How a subscriber shows a message | the `Console.WriteLine($"[{message.Topic}] ...")` in each subscriber's `Program.cs` |
| Token length | `Tokens.TokenBytes`, `Broker.Core/Tokens.cs:21` |

### A new field in the messages, for example `priority` set by the broker

1. `Broker.Core/Message.cs`: add `int Priority` to the record. JSON, the files and the HTTP stream pick it up by themselves.
2. `Broker.Core/TopicStore.cs`, in `Publish`: pass the value to `new Message(...)` (the only place a message is made).
3. Part 2 only: in `protos/broker.proto` add `int32 priority = 6;` to `Message` (a new number, never a reused one),
   and set `Priority = message.Priority` in `GrpcSubscriberStream.ToProto`.

Old files on disk still load: a missing JSON field gets its default (0).
If the publisher should send the field instead, also add it to `PublishBody` in `HttpBrokerServer.cs` (last line) and to
`PublishRequest` in the proto, and pass it through `TopicStore.Publish`.

### A new endpoint, for example `GET /topics/{topic}/messages` (the whole history)

Add a case to the `switch` in `HandleAsync` (`["topics", _, "messages"]` would then allow `GET, POST`), and a method in
`TopicStore` that returns a copy of the list under the lock.

## The tests

`tests/Broker.Tests`, run with `dotnet test` (73 tests, a few seconds). The brokers are started inside the test process on
free ports, each test with its own temp folder, so the tests run in parallel.

- `CoreTests`: topic and body rules, tokens (every result, new tokens), ids per topic, reload, leftover `.tmp`, a failed
  save rolled back, only newer messages, a slow subscriber dropped while another gets all 1010, a broken stream removed.
- `HttpBrokerTests`: 202 and delivery to 2 subscribers in order; 2 × 200 at once; a killed subscriber; `/topics` sizes;
  400 (garbage, `[]`, `null`, missing and empty fields, long body, bad topics), 404, 405 + `Allow`, 413, 500, each followed
  by a good publish; restart; leftover `.tmp`; 401 + `WWW-Authenticate`, 403, forged sender.
- `GrpcBrokerTests`: the same cases with `InvalidArgument`, `ResourceExhausted`, `Unauthenticated`, `PermissionDenied`.
  The test project generates its own gRPC client from the same `.proto`; it references the broker with the alias
  `GrpcServer`, so the broker's generated classes do not clash with the test's.
