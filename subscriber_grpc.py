"""Part 2 subscriber: shows every new message of a topic as it arrives.

    python subscriber_grpc.py <broker> <topic>
    python subscriber_grpc.py localhost:50051 grades

Subscribe answers with a stream that stays open. If the broker goes away,
the subscriber tries again every few seconds.
"""
import argparse
import time

import grpc

import broker_pb2
import broker_pb2_grpc

RETRY = 3   # seconds between two tries


def main():
    parser = argparse.ArgumentParser(description="Subscriber (Lab 4, Part 2)")
    parser.add_argument("broker", help="host:port of the broker, e.g. localhost:50051")
    parser.add_argument("topic")
    args = parser.parse_args()

    request = broker_pb2.SubscribeRequest(topic=args.topic)
    try:
        while True:
            with grpc.insecure_channel(args.broker) as channel:
                stub = broker_pb2_grpc.BrokerStub(channel)
                try:
                    print(f"subscribing to {args.topic} on {args.broker}", flush=True)
                    for msg in stub.Subscribe(request, wait_for_ready=True):
                        print(f"[{msg.topic}] {msg.sender}: {msg.body}", flush=True)
                    print("the broker closed the stream", flush=True)
                except grpc.RpcError as e:
                    if e.code() == grpc.StatusCode.INVALID_ARGUMENT:
                        print(f"refused: {e.details()}")
                        return     # a wrong topic will not get better by trying again
                    print(f"no connection to the broker ({e.code().name})", flush=True)
            print(f"trying again in {RETRY} s", flush=True)
            time.sleep(RETRY)
    except KeyboardInterrupt:
        print("bye")


if __name__ == "__main__":
    main()
