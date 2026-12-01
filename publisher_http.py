"""Part 1 publisher: every line you type is published to the topic.

    python publisher_http.py <broker> <topic> <user> [--token TOKEN]
    python publisher_http.py localhost:8080 grades teacher --token teacher-5f2c9a
"""
import argparse
import json
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen


def base_url(address):
    return address.rstrip("/") if "://" in address else "http://" + address.rstrip("/")


def error_text(e):
    """The 'error' field of a JSON error answer, if there is one."""
    try:
        return json.load(e).get("error", "")
    except (ValueError, AttributeError, OSError):
        return ""


def publish(url, user, token, text):
    data = json.dumps({"sender": user, "body": text}).encode("utf-8")
    req = Request(url, data=data, method="POST", headers={"Content-Type": "application/json"})
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    with urlopen(req, timeout=10) as resp:
        return json.load(resp)


def main():
    parser = argparse.ArgumentParser(description="Publisher (Lab 4, Part 1)")
    parser.add_argument("broker", help="host:port of the broker, e.g. localhost:8080")
    parser.add_argument("topic")
    parser.add_argument("user")
    parser.add_argument("--token", help="needed when the broker has a tokens file")
    args = parser.parse_args()

    url = f"{base_url(args.broker)}/topics/{quote(args.topic)}/messages"
    print(f"publishing to {url} as {args.user}; an empty line is skipped, Ctrl+C or Ctrl+Z to quit")
    while True:
        try:
            text = input(f"{args.user}> ")
        except (EOFError, KeyboardInterrupt):
            print()
            break
        if not text.strip():
            continue
        try:
            msg = publish(url, args.user, args.token, text)
            print(f"  accepted: #{msg['id']} at {msg['time']}")
        except HTTPError as e:
            print(f"  refused: {e.code} {e.reason}. {error_text(e)}")
        except (URLError, OSError) as e:
            print(f"  the broker is not reachable: {getattr(e, 'reason', e)}")


if __name__ == "__main__":
    main()
