"""Part 1 subscriber: shows every new message of a topic as it arrives.

    python subscriber_http.py <broker> <topic>
    python subscriber_http.py localhost:8080 grades

The broker answers GET /topics/{topic}/stream and never ends the answer:
one JSON message per line, and an empty line now and then when it is quiet.
If the broker goes away, the subscriber tries again every few seconds.
"""
import argparse
import json
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import urlopen

from publisher_http import base_url, error_text

RETRY = 3          # seconds between two tries
READ_TIMEOUT = 45  # the broker sends an empty line every 15 s, so this means it is gone


def show(msg):
    print(f"[{msg['topic']}] {msg['sender']}: {msg['body']}", flush=True)


def listen(url):
    with urlopen(url, timeout=READ_TIMEOUT) as resp:
        print(f"subscribed to {url}", flush=True)
        for line in resp:
            if line.strip():
                show(json.loads(line))
    print("the broker closed the stream", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Subscriber (Lab 4, Part 1)")
    parser.add_argument("broker", help="host:port of the broker, e.g. localhost:8080")
    parser.add_argument("topic")
    args = parser.parse_args()

    url = f"{base_url(args.broker)}/topics/{quote(args.topic)}/stream"
    try:
        while True:
            try:
                listen(url)
            except HTTPError as e:
                print(f"refused: {e.code} {e.reason}. {error_text(e)}")
                return             # a wrong topic will not get better by trying again
            except (URLError, OSError, ValueError) as e:
                print(f"no connection to the broker ({getattr(e, 'reason', e)})", flush=True)
            print(f"trying again in {RETRY} s", flush=True)
            time.sleep(RETRY)
    except KeyboardInterrupt:
        print("bye")


if __name__ == "__main__":
    main()
