"""Part 2: prints the topics of the broker (ListTopics).

    python topics_grpc.py localhost:50051
"""
import sys

import grpc

import broker_pb2
import broker_pb2_grpc

if len(sys.argv) != 2:
    sys.exit(__doc__)
with grpc.insecure_channel(sys.argv[1]) as channel:
    reply = broker_pb2_grpc.BrokerStub(channel).ListTopics(broker_pb2.ListTopicsRequest(), timeout=10)
print(f"{'topic':<20} {'messages':>8} {'subscribers':>11}")
for t in reply.topics:
    print(f"{t.topic:<20} {t.size:>8} {t.subscribers:>11}")
