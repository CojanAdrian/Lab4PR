"""Part 2 publisher: every line you type is published to the topic.

    python publisher_grpc.py <broker> <topic> <user> [--token TOKEN]
    python publisher_grpc.py localhost:50051 grades teacher --token teacher-5f2c9a71
"""
import argparse

import grpc

import broker_pb2
import broker_pb2_grpc


def main():
    parser = argparse.ArgumentParser(description="Publisher (Lab 4, Part 2)")
    parser.add_argument("broker", help="host:port of the broker, e.g. localhost:50051")
    parser.add_argument("topic")
    parser.add_argument("user")
    parser.add_argument("--token", help="needed when the broker has a tokens file")
    args = parser.parse_args()

    metadata = [("authorization", f"Bearer {args.token}")] if args.token else []
    with grpc.insecure_channel(args.broker) as channel:
        stub = broker_pb2_grpc.BrokerStub(channel)
        print(f"publishing to {args.broker}, topic {args.topic}, as {args.user}; Ctrl+C or Ctrl+Z to quit")
        while True:
            try:
                text = input(f"{args.user}> ")
            except (EOFError, KeyboardInterrupt):
                print()
                break
            if not text.strip():
                continue
            request = broker_pb2.PublishRequest(topic=args.topic, sender=args.user, body=text)
            try:
                reply = stub.Publish(request, metadata=metadata, timeout=10)
                print(f"  accepted: #{reply.id} at {reply.time.ToJsonString()}")
            except grpc.RpcError as e:
                print(f"  refused: {e.code().name}. {e.details()}")


if __name__ == "__main__":
    main()
