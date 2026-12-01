"""Laboratory Work 4, Part 1: the message broker over HTTP.

    python broker_http.py [--port 8080] [--data data] [--tokens tokens.json]

    POST /topics/{topic}/messages   {"sender", "body"} -> 202 Accepted + the message
    GET  /topics/{topic}/stream     200 OK, then one JSON message per line, for ever
    GET  /topics                    200 OK, the topics and their sizes

Only http.server from the standard library. ThreadingHTTPServer serves every
connection on its own thread, so a subscriber that keeps its answer open does
not block anybody else.
"""
import argparse
import json
import queue
import socket
import traceback
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

from auth import NotAllowed, NotAuthenticated, Tokens, bearer_token
from core import BadRequest, Broker, log_line, make_logger

MAX_REQUEST = 16 * 1024    # bytes in a POST body
HEARTBEAT = 15             # seconds; an empty line to a quiet subscriber
SOCKET_TIMEOUT = 30        # seconds; a write that waits longer means the subscriber is gone


class HttpError(Exception):
    def __init__(self, status, text, headers=None):
        super().__init__(text)
        self.status = status
        self.headers = headers or {}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"      # keep-alive, and chunked answers for the stream
    server_version = "Lab4Broker/1.0"
    timeout = SOCKET_TIMEOUT           # StreamRequestHandler puts it on the socket

    # the server object carries broker, tokens and log (see main)
    @property
    def broker(self):
        return self.server.broker

    @property
    def log(self):
        return self.server.log

    @property
    def client(self):
        host, port = self.client_address[:2]
        return f"{host.removeprefix('::ffff:')}:{port}"   # IPv4 seen through IPv6

    def do_GET(self):
        self.handle_request("GET")

    def do_POST(self):
        self.handle_request("POST")

    def do_PUT(self):
        self.handle_request("PUT")

    def do_DELETE(self):
        self.handle_request("DELETE")

    def handle_request(self, method):
        parts = urlsplit(self.path).path.strip("/").split("/")
        topic = None
        if parts == ["topics"]:
            action = "LIST"
        elif len(parts) == 3 and parts[0] == "topics" and parts[2] in ("messages", "stream"):
            action = "PUBLISH" if parts[2] == "messages" else "SUBSCRIBE"
            topic = unquote(parts[1])
        else:
            action = method
        try:
            if action == "LIST":
                self.allow(method, "GET")
                self.reply(HTTPStatus.OK, {"topics": self.broker.list_topics()})
                log_line(self.log, self.client, "LIST", None, None, "200 OK")
            elif action == "PUBLISH":
                self.allow(method, "POST")
                self.publish(topic)
            elif action == "SUBSCRIBE":
                self.allow(method, "GET")
                self.stream(topic)
            else:
                raise HttpError(HTTPStatus.NOT_FOUND, f"no such resource: {self.path}")
        except HttpError as e:
            self.fail(action, topic, e.status, str(e), e.headers)
        except BadRequest as e:
            self.fail(action, topic, HTTPStatus.BAD_REQUEST, str(e))
        except NotAuthenticated as e:
            self.fail(action, topic, HTTPStatus.UNAUTHORIZED, str(e), {"WWW-Authenticate": "Bearer"})
        except NotAllowed as e:
            self.fail(action, topic, HTTPStatus.FORBIDDEN, str(e))
        except Exception as e:
            # a bug or a full disk: answer 500, write it down, keep running
            self.log.error(traceback.format_exc().rstrip())
            self.fail(action, topic, HTTPStatus.INTERNAL_SERVER_ERROR, f"{type(e).__name__}: {e}")

    def allow(self, method, allowed):
        if method != allowed:
            raise HttpError(HTTPStatus.METHOD_NOT_ALLOWED, f"use {allowed} here", {"Allow": allowed})

    # --- POST /topics/{topic}/messages ----------------------------------

    def publish(self, topic):
        raw = self.read_body()
        publisher = None
        tokens = self.server.tokens
        if tokens is not None:
            token = bearer_token(self.headers.get("Authorization"))
            publisher = tokens.check(token, topic)
        data = self.parse_json(raw)
        # with tokens on, the token says who is publishing, whatever the body says
        sender = publisher or data.get("sender")
        msg = self.broker.publish(topic, sender, data.get("body"))
        self.reply(HTTPStatus.ACCEPTED, msg)
        log_line(self.log, f"{sender}@{self.client}", "PUBLISH", topic, msg["id"], "202 Accepted")

    def read_body(self):
        length = self.headers.get("Content-Length")
        if length is None:
            raise HttpError(HTTPStatus.LENGTH_REQUIRED, "Content-Length is missing")
        if not length.isdigit():
            raise HttpError(HTTPStatus.BAD_REQUEST, "bad Content-Length")
        if int(length) > MAX_REQUEST:
            self.close_connection = True      # we will not read that body
            raise HttpError(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, f"at most {MAX_REQUEST} bytes")
        return self.rfile.read(int(length))

    def parse_json(self, raw):
        try:
            data = json.loads(raw.decode("utf-8"))
        except ValueError:
            raise HttpError(HTTPStatus.BAD_REQUEST, "the body is not valid JSON") from None
        if not isinstance(data, dict):
            raise HttpError(HTTPStatus.BAD_REQUEST, "the body must be a JSON object")
        return data

    # --- GET /topics/{topic}/stream -------------------------------------

    def stream(self, topic):
        sub = self.broker.subscribe(topic, self.client)
        self.close_connection = True
        msg = None
        try:
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/x-ndjson; charset=utf-8")
            self.send_header("Transfer-Encoding", "chunked")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            log_line(self.log, self.client, "SUBSCRIBE", topic, None, "200 OK")

            while not sub.dropped:
                try:
                    msg = sub.mailbox.get(timeout=HEARTBEAT)
                except queue.Empty:
                    msg = None
                    self.write_chunk(b"\n")   # nothing new; also finds dead subscribers
                    continue
                self.write_chunk(json.dumps(msg, ensure_ascii=False).encode("utf-8") + b"\n")
                log_line(self.log, self.client, "DELIVER", topic, msg["id"], "ok")
        except OSError as e:
            # the subscriber is gone: forget it, the others do not notice
            if msg is not None:
                log_line(self.log, self.client, "DELIVER", topic, msg["id"], f"failed: {e}")
        finally:
            self.broker.unsubscribe(sub)
            log_line(self.log, self.client, "UNSUBSCRIBE", topic, None, "connection closed")

    def write_chunk(self, data):
        self.wfile.write(b"%x\r\n%s\r\n" % (len(data), data))

    # --- answers --------------------------------------------------------

    def reply(self, status, obj, headers=None):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def fail(self, action, topic, status, text, headers=None):
        log_line(self.log, self.client, action, topic, None, f"{status.value} {status.phrase}: {text}")
        try:
            self.reply(status, {"error": text}, headers)
        except OSError:
            pass                       # the client left before the answer

    # requests that http.server rejects by itself (bad request line, ...)
    def log_error(self, fmt, *args):
        log_line(self.log, self.client, "ERROR", None, None, fmt % args)

    def log_request(self, code="-", size="-"):
        pass                           # we write our own line for every request


class Server(ThreadingHTTPServer):
    # One socket for IPv4 and IPv6. Without it, "localhost" on Windows first
    # tries ::1, waits 2 s for nothing, and only then goes to 127.0.0.1.
    address_family = socket.AF_INET6
    daemon_threads = True

    def server_bind(self):
        self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        super().server_bind()


def main():
    parser = argparse.ArgumentParser(description="Message broker over HTTP (Lab 4, Part 1)")
    parser.add_argument("--host", default="::", help="default: every address, IPv4 and IPv6")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--data", default="data", help="folder for the messages (Task 2)")
    parser.add_argument("--tokens", help="tokens file (Task 3); without it anybody can publish")
    parser.add_argument("--log", default="broker_http.log")
    args = parser.parse_args()

    log = make_logger(args.log)
    server = Server((args.host, args.port), Handler)
    server.log = log
    server.broker = Broker(args.data, log)
    server.tokens = Tokens(args.tokens) if args.tokens else None

    log.info("HTTP broker on port %d, data in %s/, tokens: %s",
             args.port, args.data, args.tokens or "off")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("stopped")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
