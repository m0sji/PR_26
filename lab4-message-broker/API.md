# The broker API

## Part 1: HTTP

Every body is JSON in UTF-8. The broker answers JSON with `Content-Type: application/json; charset=utf-8`,
and every error as `{"error":"..."}`.

### The message

```json
{"id":17,"topic":"grades","sender":"teacher","body":"Lab 3 grades are online","time":"2026-12-06T10:15:00.123Z"}
```

| Field | Type | Who sets it |
|---|---|---|
| `id` | integer (`long`) | the broker: 1, 2, 3, ... in each topic |
| `topic` | string | the path of the publish |
| `sender` | string | the broker: the name of the publisher's token |
| `body` | string, 1 to 1000 characters | the publisher |
| `time` | ISO 8601, UTC, milliseconds | the broker, when it accepts the message |

A topic name matches `^[a-z0-9_-]{1,32}$`.

### Requests

| Request | Needs a token | Answer |
|---|---|---|
| `POST /topics/{topic}/messages` | yes | `202 Accepted` + the message |
| `GET /topics/{topic}/stream` | no | `200 OK`, then the messages as they arrive |
| `GET /topics` | no | `200 OK` + `[{"topic":"grades","size":17}]` |

#### POST /topics/{topic}/messages

```
POST /topics/grades/messages HTTP/1.1
Authorization: Bearer 80b7f98d052305a0
Content-Type: application/json

{"sender":"teacher","body":"Lab 3 grades are online"}
```

The broker checks, in this order, and answers with the first problem:

| Check | Answer |
|---|---|
| the topic name is valid | `400` |
| there is a token, and it is in `tokens.json` | `401` + `WWW-Authenticate: Bearer` |
| the token allows this topic | `403` |
| the request body is at most 16 KB (16384 bytes) | `413` |
| the body is a JSON object | `400` (`bad JSON`) |
| `body` is there, not empty, at most 1000 characters | `400` |

Then, under one lock, it gives the message the next id and the time, saves the topic to disk and puts the
message in the queue; it answers `202 Accepted` with the message at once, without waiting for the subscribers.

`sender` may be sent, as the PDF says, but it is ignored: the stored sender is the token's name, so nobody can sign as somebody else.

#### GET /topics/{topic}/stream

```
HTTP/1.1 200 OK
Content-Type: application/x-ndjson
Transfer-Encoding: chunked

{"id":18,"topic":"grades","sender":"teacher","body":"...","time":"..."}
{"id":19,"topic":"grades","sender":"ana","body":"...","time":"..."}

```

- The answer stays open. Its format is NDJSON: one JSON message per line, flushed after each line.
- Only messages published after the subscription are sent, in the order of their ids, each once.
- An empty line is sent right away (so the headers leave at once) and then every 15 s with no messages,
  so that the broker finds out when a subscriber is gone. Clients skip empty lines.
- A bad topic name gets `400` before the stream starts. Subscribing to a topic with no messages yet is fine.

#### GET /topics

```json
[{"topic":"grades","size":17},{"topic":"news","size":2}]
```

Sorted by name; `size` is the number of messages kept.

### Errors

| Code | When |
|---|---|
| 400 Bad Request | bad JSON, a missing field, an empty or too long body, a bad topic name |
| 401 Unauthorized | no `Authorization: Bearer` header, or an unknown token; with `WWW-Authenticate: Bearer` |
| 403 Forbidden | a good token, but not for this topic |
| 404 Not Found | any other path |
| 405 Method Not Allowed | a known path, another method; with `Allow: GET` or `Allow: POST` |
| 413 Payload Too Large | the request body is over 16 KB |
| 500 Internal Server Error | an exception while handling the request (for example, the disk is full) |

Every request is handled in a `try/catch`: a bad request gets an error and a log line, and the broker goes on.

### Trying it with curl

```bash
curl -v http://localhost:8080/topics
curl -N http://localhost:8080/topics/grades/stream
curl -v -X POST -H "Authorization: Bearer 80b7f98d052305a0" -H "Content-Type: application/json" \
     -d '{"sender":"teacher","body":"Lab 3 grades are online"}' http://localhost:8080/topics/grades/messages
curl -v -X POST -d '{"body":"x"}' http://localhost:8080/topics/grades/messages
curl -v -X POST -H "Authorization: Bearer 3c41e9a7b2d05f86" -d '{"body":"x"}' http://localhost:8080/topics/grades/messages
curl -v -X POST -H "Authorization: Bearer 80b7f98d052305a0" -d '{bad' http://localhost:8080/topics/grades/messages
curl -v http://localhost:8080/nothing
curl -v -X DELETE http://localhost:8080/topics
```

## The log

One line per request and per delivery, in the window and in `logs/broker.log`: the time, the client, the topic, the id and the result.

```
2026-12-06 10:15:00.120 192.168.1.30:50110 GET grades stream -> 200 subscribed
2026-12-06 10:15:00.123 192.168.1.20:51432 POST grades id=17 teacher -> 202
2026-12-06 10:15:00.125 deliver grades id=17 -> 192.168.1.30:50110 ok
2026-12-06 10:15:09.410 deliver grades id=18 -> 192.168.1.30:50110 gone (HttpListenerException)
2026-12-06 10:15:11.002 192.168.1.40:50200 POST grades -> 401 no token: send Authorization: Bearer <token>
2026-12-06 10:15:12.310 192.168.1.40:50201 POST grades -> 403 ana may not publish to grades
2026-12-06 10:15:13.774 192.168.1.40:50202 DELETE /topics -> 405 use GET on /topics
```

`gone` means the broker could not write to that subscriber and forgot it; `too slow, dropped` means it
had 1000 messages waiting; `stream closed` means the subscriber or the broker ended the stream.
The gRPC broker writes the same lines, with the call name in place of the method and a gRPC status in place of the HTTP code:
`Publish grades id=17 teacher -> OK`, `Publish grades -> Unauthenticated no token`.

## Part 2: gRPC

`protos/broker.proto` is the contract. Every gRPC program includes the same file, and `Grpc.Tools` generates the
C# code from it at build time (`GrpcServices="Server"` in the broker, `"Client"` in the publisher, the subscriber and the tests).
The gRPC broker listens with HTTP/2 without TLS on port 50051, and has no HTTP API.

```proto
service Broker {
  rpc Publish (PublishRequest) returns (PublishReply);
  rpc Subscribe (SubscribeRequest) returns (stream Message);
  rpc ListTopics (ListTopicsRequest) returns (ListTopicsReply);
}
```

| Part | What it is |
|---|---|
| `package broker;` | the name of the service on the wire: `/broker.Broker/Publish` |
| `option csharp_namespace = "MessageBroker.Contract";` | the C# namespace of the generated code; it keeps the generated `Message` apart from `MessageBroker.Core.Message` |
| `Message {id, topic, sender, body, time}` | the message, exactly as in the PDF; `time` is a `google.protobuf.Timestamp` |
| `PublishRequest {topic, body}` | no `sender`: the broker takes it from the token |
| `PublishReply {id, time}` | what the broker gave the message |
| `SubscribeRequest {topic}` | one request; the answer is a stream of `Message` |
| `ListTopicsRequest {}` | empty, but its own type, so that fields can be added later without changing the call |
| `ListTopicsReply {repeated TopicInfo topics}`, `TopicInfo {topic, size}` | like `GET /topics` |

The numbers (`= 1`, `= 2`, ...) are what travels, not the names: a field may be renamed, but its number never reused.

### Calls

- **Publish** (unary): needs the metadata `authorization: Bearer <token>`. It is checked in the same order as the HTTP POST,
  then the message goes into the same queue and the reply comes at once with its id and time.
- **Subscribe** (server streaming): sends the response headers as soon as the subscription exists, then every new message
  of the topic, for as long as the stream is open. It ends when the client cancels, when the connection dies
  (HTTP/2 pings every 15 s find dead connections), or when the broker stops.
- **ListTopics** (unary): the topics and their sizes.

### Status codes

| HTTP (Part 1) | gRPC (Part 2) | When |
|---|---|---|
| 202 | OK | published |
| 400 | InvalidArgument | bad topic name, empty or too long body |
| 401 + `WWW-Authenticate` | Unauthenticated | no token, unknown token |
| 403 | PermissionDenied | the token does not allow the topic |
| 413 | ResourceExhausted | the request is over 16 KB (gRPC's own `MaxReceiveMessageSize`) |
| 404, 405 | Unimplemented | there are no paths or methods to get wrong: the client is generated |
| 500 | Unknown / Internal | an exception in the call |

The clients catch `RpcException` and print `StatusCode` and `Status.Detail`. The publisher uses a 10 s deadline
(the gRPC form of `HttpClient.Timeout`); a deadline gives `DeadlineExceeded`, a broker that is down gives `Unavailable`.
