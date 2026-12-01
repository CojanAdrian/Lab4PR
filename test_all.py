"""Checks the three tasks of both parts. Starts the brokers by itself.

    python test_all.py          (about 30 seconds)

Every broker runs with its own folder in test_data/, so data/ is not touched.
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import grpc

import broker_pb2
import broker_pb2_grpc

HERE = os.path.dirname(os.path.abspath(__file__))
TEST_DIR = os.path.join(HERE, "test_data")
TEACHER, ANA = "teacher-5f2c9a71", "ana-81d07e3b"
N = 50                     # messages per publisher in the concurrency test

failures = 0


def check(name, ok, detail=""):
    global failures
    failures += not ok
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not ok else ""))


def start_broker(script, port, name):
    data = os.path.join(TEST_DIR, name)
    cmd = [sys.executable, os.path.join(HERE, script), "--port", str(port), "--data", data,
           "--tokens", os.path.join(HERE, "tokens.json"), "--log", os.path.join(TEST_DIR, name + ".log")]
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    for _ in range(50):                                  # wait until it listens
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return proc
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"{script} did not start")


def in_order(ids):
    return ids == sorted(ids) and len(ids) == len(set(ids))


# --- Part 1 ---------------------------------------------------------------

def http(method, url, body=None, token=None):
    data = None if body is None else (body if isinstance(body, bytes) else json.dumps(body).encode())
    req = Request(url, data=data, method=method)
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    try:
        with urlopen(req, timeout=10) as resp:
            return resp.status, dict(resp.headers), json.load(resp)
    except HTTPError as e:
        return e.code, dict(e.headers), json.load(e)


class HttpSubscriber(threading.Thread):
    def __init__(self, base, topic):
        super().__init__(daemon=True)
        self.resp = urlopen(f"{base}/topics/{topic}/stream", timeout=30)
        self.got = []
        self.start()

    def run(self):
        try:
            for line in self.resp:
                if line.strip():
                    self.got.append(json.loads(line))
        except (OSError, ValueError, AttributeError):
            pass                       # the test closed this stream on purpose


def test_http():
    print("Part 1: HTTP")
    port = 8181
    base = f"http://127.0.0.1:{port}"
    proc = start_broker("broker_http.py", port, "http")
    try:
        print(" Task 1: publish and deliver")
        subs = [HttpSubscriber(base, "grades"), HttpSubscriber(base, "grades")]
        news = HttpSubscriber(base, "news")
        stalled = urlopen(f"{base}/topics/grades/stream", timeout=30)   # never read
        time.sleep(0.3)

        status, _, msg = http("POST", f"{base}/topics/grades/messages",
                              {"sender": "teacher", "body": "Lab 3 grades are online"}, TEACHER)
        check("publish answers 202 with id, topic, time", status == 202 and msg["id"] == 1
              and msg["topic"] == "grades" and "time" in msg, f"{status} {msg}")

        def publisher(k):
            for i in range(N):
                http("POST", f"{base}/topics/grades/messages",
                     {"sender": "teacher", "body": f"p{k} {i}"}, TEACHER)
        threads = [threading.Thread(target=publisher, args=(k,)) for k in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        time.sleep(1)

        for i, s in enumerate(subs):
            ids = [m["id"] for m in s.got]
            check(f"subscriber {i + 1} got all {2 * N + 1} messages, in order, once",
                  ids == list(range(1, 2 * N + 2)), f"got {len(ids)}")
        check("the subscriber of another topic got nothing", news.got == [])
        stalled.close()
        subs[0].resp.close()
        http("POST", f"{base}/topics/grades/messages", {"sender": "t", "body": "after"}, TEACHER)
        time.sleep(0.5)
        check("a closed subscriber does not stop the others", subs[1].got[-1]["body"] == "after")

        status, _, body = http("GET", f"{base}/topics")
        sizes = {t["topic"]: t["size"] for t in body["topics"]}
        check("GET /topics gives the sizes", status == 200 and sizes.get("grades") == 2 * N + 2, body)

        print(" errors")
        check("bad JSON -> 400", http("POST", f"{base}/topics/grades/messages", b"{oops", TEACHER)[0] == 400)
        check("no body field -> 400", http("POST", f"{base}/topics/grades/messages", {"x": 1}, TEACHER)[0] == 400)
        check("bad topic name -> 400", http("GET", f"{base}/topics/Bad%20Name/stream")[0] == 400)
        check("unknown path -> 404", http("GET", f"{base}/nothing")[0] == 404)
        check("wrong method -> 405", http("DELETE", f"{base}/topics")[0] == 405)
        check("too big -> 413", http("POST", f"{base}/topics/grades/messages", b"x" * 100_000, TEACHER)[0] == 413)
        with socket.create_connection(("127.0.0.1", port)) as s:
            s.sendall(b"this is not http\r\n\r\n")
            s.recv(100)
        check("the broker is still alive after all that", http("GET", f"{base}/topics")[0] == 200)

        print(" Task 3: strangers")
        url = f"{base}/topics/grades/messages"
        status, headers, _ = http("POST", url, {"sender": "x", "body": "x"})
        check("no token -> 401 + WWW-Authenticate: Bearer",
              status == 401 and headers.get("WWW-Authenticate") == "Bearer", status)
        check("unknown token -> 401", http("POST", url, {"sender": "x", "body": "x"}, "nope")[0] == 401)
        check("good token, wrong topic -> 403", http("POST", url, {"sender": "ana", "body": "x"}, ANA)[0] == 403)
        status, _, msg = http("POST", f"{base}/topics/news/messages", {"sender": "fake", "body": "hi"}, ANA)
        check("good token, its topic -> 202, sender from the token",
              status == 202 and msg["sender"] == "ana", msg)

        print(" Task 2: restarts")
        proc.kill()                                     # no clean shutdown
        proc.wait()
        proc = start_broker("broker_http.py", port, "http")
        _, _, body = http("GET", f"{base}/topics")
        sizes = {t["topic"]: t["size"] for t in body["topics"]}
        check("after a kill and a restart nothing is lost", sizes.get("grades") == 2 * N + 2, sizes)
        _, _, msg = http("POST", url, {"sender": "t", "body": "back"}, TEACHER)
        check("the ids go on", msg["id"] == 2 * N + 3, msg)
    finally:
        proc.kill()


# --- Part 2 ---------------------------------------------------------------

class GrpcSubscriber(threading.Thread):
    def __init__(self, stub, topic):
        super().__init__(daemon=True)
        self.call = stub.Subscribe(broker_pb2.SubscribeRequest(topic=topic))
        self.got = []
        self.start()

    def run(self):
        try:
            for m in self.call:
                self.got.append(m)
        except grpc.RpcError:
            pass


def test_grpc():
    print("Part 2: gRPC")
    port = 50181
    proc = start_broker("broker_grpc.py", port, "grpc")
    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    stub = broker_pb2_grpc.BrokerStub(channel)

    def publish(topic, body, token, sender="teacher"):
        md = [("authorization", f"Bearer {token}")] if token else []
        return stub.Publish(broker_pb2.PublishRequest(topic=topic, sender=sender, body=body),
                            metadata=md, timeout=10)

    def code_of(fn):
        try:
            fn()
            return grpc.StatusCode.OK
        except grpc.RpcError as e:
            return e.code()

    try:
        print(" Task 1: publish and deliver")
        subs = [GrpcSubscriber(stub, "grades"), GrpcSubscriber(stub, "grades")]
        time.sleep(0.5)
        check("Publish answers with id 1", publish("grades", "first", TEACHER).id == 1)

        def publisher(k):
            for i in range(N):
                publish("grades", f"p{k} {i}", TEACHER)
        threads = [threading.Thread(target=publisher, args=(k,)) for k in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        time.sleep(1)
        for i, s in enumerate(subs):
            ids = [m.id for m in s.got]
            check(f"subscriber {i + 1} got all {2 * N + 1} messages, in order, once",
                  ids == list(range(1, 2 * N + 2)), f"got {len(ids)}")
        check("messages carry topic, sender and time",
              subs[0].got[0].topic == "grades" and subs[0].got[0].sender == "teacher"
              and subs[0].got[0].time.seconds > 0)
        subs[0].call.cancel()
        publish("grades", "after", TEACHER)
        time.sleep(0.5)
        check("a cancelled subscriber does not stop the others", subs[1].got[-1].body == "after")
        sizes = {t.topic: t.size for t in stub.ListTopics(broker_pb2.ListTopicsRequest()).topics}
        check("ListTopics gives the sizes", sizes.get("grades") == 2 * N + 2, sizes)
        check("bad topic -> INVALID_ARGUMENT",
              code_of(lambda: list(stub.Subscribe(broker_pb2.SubscribeRequest(topic="No Such")))) ==
              grpc.StatusCode.INVALID_ARGUMENT)
        check("empty body -> INVALID_ARGUMENT",
              code_of(lambda: publish("grades", "", TEACHER)) == grpc.StatusCode.INVALID_ARGUMENT)

        print(" Task 3: strangers")
        check("no token -> UNAUTHENTICATED",
              code_of(lambda: publish("grades", "x", None)) == grpc.StatusCode.UNAUTHENTICATED)
        check("unknown token -> UNAUTHENTICATED",
              code_of(lambda: publish("grades", "x", "nope")) == grpc.StatusCode.UNAUTHENTICATED)
        check("good token, wrong topic -> PERMISSION_DENIED",
              code_of(lambda: publish("grades", "x", ANA)) == grpc.StatusCode.PERMISSION_DENIED)
        check("good token, its topic -> OK", code_of(lambda: publish("news", "hi", ANA)) == grpc.StatusCode.OK)

        print(" Task 2: restarts")
        proc.kill()
        proc.wait()
        proc = start_broker("broker_grpc.py", port, "grpc")
        sizes = {t.topic: t.size for t in stub.ListTopics(broker_pb2.ListTopicsRequest(),
                                                          wait_for_ready=True, timeout=10).topics}
        check("after a kill and a restart nothing is lost", sizes.get("grades") == 2 * N + 2, sizes)
        check("the ids go on", publish("grades", "back", TEACHER).id == 2 * N + 3)
    finally:
        channel.close()
        proc.kill()


if __name__ == "__main__":
    shutil.rmtree(TEST_DIR, ignore_errors=True)
    os.makedirs(TEST_DIR)
    test_http()
    test_grpc()
    print("all checks passed" if failures == 0 else f"{failures} check(s) FAILED")
    sys.exit(1 if failures else 0)
