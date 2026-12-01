# Lab 4 — A Message Broker

Language: **Python 3.10+**.
Part 1 uses only the standard library (`http.server`, `urllib`, `threading`, `queue`).
Part 2 uses `grpcio` and `grpcio-tools`.

## Files

| File | What it is |
|---|---|
| `core.py` | the broker itself: topics, ids, the queue, the delivery thread, saving to disk. Used by both parts |
| `auth.py` | the tokens file and the token check (Task 3). Used by both parts |
| `broker_http.py`, `publisher_http.py`, `subscriber_http.py`, `topics_http.py` | Part 1 |
| `broker.proto` | Part 2 contract |
| `broker_grpc.py`, `publisher_grpc.py`, `subscriber_grpc.py`, `topics_grpc.py` | Part 2 |
| `tokens.json` | example tokens: who may publish where |
| `test_all.py` | checks all tasks of both parts |

## Setup

```
pip install -r requirements.txt                                                     # only for Part 2
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. broker.proto     # makes broker_pb2*.py
```

The second command has to run again after every change to `broker.proto`. The generated files are not in git.

## Run — Part 1 (HTTP)

```
python broker_http.py --port 8080 --tokens tokens.json
python subscriber_http.py localhost:8080 grades
python publisher_http.py  localhost:8080 grades teacher --token teacher-5f2c9a71
python topics_http.py     localhost:8080
```

## Run — Part 2 (gRPC)

```
python broker_grpc.py --port 50051 --tokens tokens.json
python subscriber_grpc.py localhost:50051 grades
python publisher_grpc.py  localhost:50051 grades teacher --token teacher-5f2c9a71
python topics_grpc.py     localhost:50051
```

Options for both brokers:

| Option | Default | |
|---|---|---|
| `--port` | 8080 / 50051 | |
| `--data` | `data` | folder with one `<topic>.json` per topic (Task 2) |
| `--tokens` | off | without it anybody can publish (Task 1 only) |
| `--log` | `broker_http.log` / `broker_grpc.log` | the log is also printed on the screen |
| `--workers` | 100 | gRPC only: threads in the pool, an open stream keeps one |

Both brokers use `data/` by default, so the gRPC broker continues from where the HTTP one stopped (same topics, same ids).
Don't run the two at the same time on the same folder.

From another computer, use the broker's IP (`ipconfig` / `ip a`) instead of `localhost`. The broker listens on all
addresses. On Windows, allow Python through the firewall the first time.

## The HTTP API

| Request | What it does | Answer |
|---|---|---|
| `POST /topics/{topic}/messages` with `{"sender": "...", "body": "..."}` | queues a message | `202 Accepted` + the message |
| `GET /topics/{topic}/stream` | new messages, as they arrive | `200 OK`, chunked, one JSON message per line |
| `GET /topics` | the topics and their sizes | `200 OK`, `{"topics": [{"topic", "size", "subscribers"}]}` |

A message: `{"id": 17, "topic": "grades", "sender": "teacher", "body": "Lab 3 grades are online", "time": "2026-11-27T13:05:09.123Z"}`

The stream stays open forever. When nothing happens for 15 s, the broker sends an empty line. The subscriber skips it.
It keeps the connection alive, and if the write fails the broker knows the subscriber is gone.

Errors are JSON too, `{"error": "..."}`:

| Status | When |
|---|---|
| 400 | not JSON, `sender`/`body` missing or empty, body > 4000 chars, bad topic name (`a-z 0-9 - _`, at most 64) |
| 401 + `WWW-Authenticate: Bearer` | no token, or a token not in the file |
| 403 | the token may not publish to this topic |
| 404 / 405 / 411 / 413 | unknown path / wrong method / no `Content-Length` / request > 16 KB |
| 500 | a bug, or the disk is full. Logged with the traceback, and the broker keeps running |

In gRPC the same cases are `INVALID_ARGUMENT`, `UNAUTHENTICATED`, `PERMISSION_DENIED` and `INTERNAL`.
The token goes in the metadata `authorization: Bearer <token>`.

## How it works

```
 publisher --POST--> request thread --(lock: id, time, save to disk, put in queue)--> queue
                                                                                       |
                                                         delivery thread <-------------+
                                                               | puts the message in the mailbox
                                                               v of every subscriber of the topic
                                   subscriber thread (one per open stream) --writes--> subscriber
```

- **Concurrency.** `ThreadingHTTPServer` (and the gRPC thread pool) serve every request on its own thread.
  `Broker.lock` protects the topics and the subscribers. While a publish holds it, it gives the id, appends the
  message, saves the file and puts the message in the queue. Two publishers can never get the same id, and the
  queue always has the messages in id order.
- **Producer / consumer.** The requests are the producers. One delivery thread is the consumer: it takes the messages
  out of the `queue.Queue` and puts each one in the mailbox of every subscriber of its topic.
- **Why a mailbox per subscriber.** If the delivery thread wrote to the sockets itself, one subscriber that stops
  reading would block the delivery to everybody. Now the delivery thread only puts the message into small queues,
  and every subscriber's own thread writes to its socket. A subscriber that is gone makes its write fail, and its
  thread unsubscribes it. A subscriber that is 1000 messages behind is dropped.
- **Restarts (Task 2).** Every topic is one file, `data/<topic>.json`. A publish writes the whole topic to
  `<topic>.json.tmp`, does `fsync`, then `os.replace` over the old file. `os.replace` is atomic, so a broker killed in
  the middle leaves either the old file or the new one. The broker saves before it answers 202, so an accepted
  message is on disk. At start it loads every file, and the next id is the last id + 1.
- **Strangers (Task 3).** `tokens.json` maps each token to a publisher name and its topics. With tokens on, the
  broker takes the sender's name from the token, not from the body, so nobody can publish as somebody else.

## Tests

```
python test_all.py      # about 20 seconds, starts the brokers by itself
```

It checks, for both parts: two publishers in parallel (2 × 50 messages) and two subscribers that get all of them
once and in order, that a closed or stuck subscriber does not stop the others, every error code, the
tokens, and a `kill` of the broker followed by a restart (nothing lost, the ids go on). Data and logs go to `test_data/`.

## At the defense

1. `python broker_http.py --tokens tokens.json` on one computer.
2. Two `subscriber_http.py ... grades` and two `publisher_http.py ... grades teacher --token teacher-5f2c9a71`,
   split over two computers. Messages from both publishers show up on both subscribers, with different ids.
3. Close one subscriber with Ctrl+C. The other one keeps getting messages.
4. Kill the broker and start it again. The subscribers reconnect by themselves, `topics_http.py` shows the same sizes,
   and the next publish gets the next id.
5. `publisher_http.py ... grades ana --token ana-81d07e3b` gives 403. Without `--token` it gives 401.
6. The same with the `_grpc` programs on port 50051.
