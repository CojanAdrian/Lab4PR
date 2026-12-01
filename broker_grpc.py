"""Laboratory Work 4, Part 2: the message broker over gRPC.

    python broker_grpc.py [--port 50051] [--data data] [--tokens tokens.json]

The same Broker as in Part 1 (core.py); only the way the programs talk changes.
The calls are in broker.proto; broker_pb2*.py are generated from it.

grpc.server runs every call on a thread of its pool, and an open Subscribe
keeps its thread for as long as the stream lives, so the pool must be bigger
than the number of subscribers we expect (--workers).
"""
import argparse
import queue
import traceback
from concurrent import futures
from urllib.parse import unquote

import grpc
from google.protobuf.timestamp_pb2 import Timestamp

import broker_pb2
import broker_pb2_grpc
from auth import NotAllowed, NotAuthenticated, Tokens, bearer_token
from core import BadRequest, Broker, check_topic, log_line, make_logger

POLL = 1.0   # seconds; how often an idle Subscribe checks that its client is still there


def timestamp(iso_time):
    ts = Timestamp()
    ts.FromJsonString(iso_time)
    return ts


def to_proto(msg):
    return broker_pb2.Message(id=msg["id"], topic=msg["topic"], sender=msg["sender"],
                              body=msg["body"], time=timestamp(msg["time"]))


def client_of(context):
    # "ipv4:127.0.0.1:53211" -> "127.0.0.1:53211", "ipv6:%5B::1%5D:53211" -> "[::1]:53211"
    return unquote(context.peer().partition(":")[2])


class BrokerService(broker_pb2_grpc.BrokerServicer):
    def __init__(self, broker, tokens, log):
        self.broker = broker
        self.tokens = tokens
        self.log = log

    def Publish(self, request, context):
        client = client_of(context)
        try:
            sender = request.sender
            if self.tokens is not None:
                # metadata keys are always lowercase in gRPC
                token = bearer_token(dict(context.invocation_metadata()).get("authorization"))
                sender = self.tokens.check(token, request.topic)
            msg = self.broker.publish(request.topic, sender, request.body)
        except BadRequest as e:
            code, text = grpc.StatusCode.INVALID_ARGUMENT, str(e)
        except NotAuthenticated as e:
            code, text = grpc.StatusCode.UNAUTHENTICATED, str(e)
        except NotAllowed as e:
            code, text = grpc.StatusCode.PERMISSION_DENIED, str(e)
        except Exception as e:
            self.log.error(traceback.format_exc().rstrip())
            code, text = grpc.StatusCode.INTERNAL, f"{type(e).__name__}: {e}"
        else:
            log_line(self.log, f"{sender}@{client}", "PUBLISH", msg["topic"], msg["id"], "OK")
            return broker_pb2.PublishReply(id=msg["id"], time=timestamp(msg["time"]))

        log_line(self.log, client, "PUBLISH", request.topic, None, f"{code.name}: {text}")
        context.abort(code, text)      # raises, the call ends here

    def Subscribe(self, request, context):
        client = client_of(context)
        topic = request.topic
        try:
            check_topic(topic)
        except BadRequest as e:
            log_line(self.log, client, "SUBSCRIBE", topic, None, f"INVALID_ARGUMENT: {e}")
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))

        sub = self.broker.subscribe(topic, client)
        log_line(self.log, client, "SUBSCRIBE", topic, None, "OK")
        try:
            while context.is_active() and not sub.dropped:
                try:
                    msg = sub.mailbox.get(timeout=POLL)
                except queue.Empty:
                    continue
                yield to_proto(msg)
                log_line(self.log, client, "DELIVER", topic, msg["id"], "ok")
        finally:
            # also runs when the client goes away: gRPC closes this generator
            self.broker.unsubscribe(sub)
            log_line(self.log, client, "UNSUBSCRIBE", topic, None, "stream closed")

    def ListTopics(self, request, context):
        topics = [broker_pb2.TopicInfo(**t) for t in self.broker.list_topics()]
        log_line(self.log, client_of(context), "LIST", None, None, "OK")
        return broker_pb2.ListTopicsReply(topics=topics)


def main():
    parser = argparse.ArgumentParser(description="Message broker over gRPC (Lab 4, Part 2)")
    parser.add_argument("--port", type=int, default=50051)
    parser.add_argument("--data", default="data", help="folder for the messages (Task 2)")
    parser.add_argument("--tokens", help="tokens file (Task 3); without it anybody can publish")
    parser.add_argument("--workers", type=int, default=100, help="threads, at least one per subscriber")
    parser.add_argument("--log", default="broker_grpc.log")
    args = parser.parse_args()

    log = make_logger(args.log)
    broker = Broker(args.data, log)
    tokens = Tokens(args.tokens) if args.tokens else None

    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=args.workers),
        options=[
            # ping idle connections, so a subscriber whose computer vanished is noticed
            ("grpc.keepalive_time_ms", 20_000),
            ("grpc.keepalive_timeout_ms", 10_000),
        ])
    broker_pb2_grpc.add_BrokerServicer_to_server(BrokerService(broker, tokens, log), server)
    server.add_insecure_port(f"[::]:{args.port}")
    server.start()
    log.info("gRPC broker on port %d, data in %s/, tokens: %s",
             args.port, args.data, args.tokens or "off")
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        log.info("stopped")
        server.stop(grace=1)


if __name__ == "__main__":
    main()
