"""The broker itself: topics, the queue, the delivery thread and the files on disk.

Nothing here knows about HTTP or gRPC. broker_http.py (Part 1) and
broker_grpc.py (Part 2) are two front ends over the same Broker class.

    publish()  -> id + time, save to disk, put in the queue    (producers)
    _deliver() -> take from the queue, hand to every subscriber (consumer)

Every subscriber has its own small queue (its "mailbox"). The thread that
serves the subscriber's connection takes messages out of it and writes them
to the network, so one slow subscriber never stops the delivery to the others.
"""
import json
import logging
import os
import queue
import re
import sys
import threading
from datetime import datetime, timezone

# lowercase only: on Windows "News.json" and "news.json" would be the same file
TOPIC_NAME = re.compile(r"^[a-z0-9_-]{1,64}$")
MAX_SENDER = 64          # characters
MAX_BODY = 4000          # characters
MAILBOX_SIZE = 1000      # a subscriber this far behind is dropped


class BadRequest(Exception):
    """Something wrong in a request. The text is sent back to the client."""


def check_topic(topic):
    if not isinstance(topic, str) or not TOPIC_NAME.match(topic):
        raise BadRequest("topic must be 1-64 characters: a-z, 0-9, '-' or '_'")


def check_message(sender, body):
    if not isinstance(sender, str) or not sender.strip():
        raise BadRequest("'sender' must be a non-empty string")
    if len(sender) > MAX_SENDER:
        raise BadRequest(f"'sender' is longer than {MAX_SENDER} characters")
    if not isinstance(body, str) or not body.strip():
        raise BadRequest("'body' must be a non-empty string")
    if len(body) > MAX_BODY:
        raise BadRequest(f"'body' is longer than {MAX_BODY} characters")


def now_utc():
    # 2026-11-27T13:05:09.123Z  (the form JSON and protobuf Timestamp both accept)
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Subscriber:
    def __init__(self, topic, client):
        self.topic = topic
        self.client = client
        self.mailbox = queue.Queue(maxsize=MAILBOX_SIZE)
        self.dropped = False     # set by the delivery thread if the mailbox overflows


class Broker:
    def __init__(self, data_dir, log):
        self.data_dir = data_dir
        self.log = log
        self.lock = threading.Lock()   # protects topics and subscribers
        self.topics = {}               # topic -> list of messages, oldest first
        self.subscribers = {}          # topic -> set of Subscriber
        self.queue = queue.Queue()     # messages waiting for delivery

        os.makedirs(data_dir, exist_ok=True)
        self._load()
        threading.Thread(target=self._deliver, name="delivery", daemon=True).start()

    # --- called by the request threads ----------------------------------

    def publish(self, topic, sender, body):
        check_topic(topic)
        check_message(sender, body)
        with self.lock:
            messages = self.topics.setdefault(topic, [])
            msg = {
                "id": messages[-1]["id"] + 1 if messages else 1,
                "topic": topic,
                "sender": sender,
                "body": body,
                "time": now_utc(),
            }
            messages.append(msg)
            try:
                self._save(topic)
            except OSError:
                messages.pop()         # not on disk -> not accepted
                if not messages:
                    del self.topics[topic]
                raise
            # still inside the lock: the queue gets the messages in id order
            self.queue.put(msg)
        return msg

    def subscribe(self, topic, client):
        check_topic(topic)
        sub = Subscriber(topic, client)
        with self.lock:
            self.subscribers.setdefault(topic, set()).add(sub)
        return sub

    def unsubscribe(self, sub):
        with self.lock:
            subs = self.subscribers.get(sub.topic)
            if subs is not None:
                subs.discard(sub)
                if not subs:
                    del self.subscribers[sub.topic]

    def list_topics(self):
        with self.lock:
            names = sorted(set(self.topics) | set(self.subscribers))
            return [{"topic": name,
                     "size": len(self.topics.get(name, [])),
                     "subscribers": len(self.subscribers.get(name, ()))}
                    for name in names]

    # --- the delivery thread --------------------------------------------

    def _deliver(self):
        while True:
            msg = self.queue.get()
            with self.lock:
                subs = list(self.subscribers.get(msg["topic"], ()))
            for sub in subs:
                try:
                    sub.mailbox.put_nowait(msg)
                except queue.Full:
                    sub.dropped = True
                    self.unsubscribe(sub)
                    log_line(self.log, sub.client, "DELIVER", msg["topic"], msg["id"],
                             f"failed: {MAILBOX_SIZE} messages not read, subscriber dropped")

    # --- disk -----------------------------------------------------------

    def _path(self, topic):
        return os.path.join(self.data_dir, topic + ".json")

    def _save(self, topic):
        # Write the whole topic to a temporary file, then rename it over the old
        # one. os.replace is atomic: after a crash there is either the old file
        # or the new one, never half of a file.
        path = self._path(topic)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.topics[topic], f, ensure_ascii=False, indent=1)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)

    def _load(self):
        for name in sorted(os.listdir(self.data_dir)):
            topic, ext = os.path.splitext(name)
            if ext != ".json" or not TOPIC_NAME.match(topic):
                continue               # also skips a .json.tmp left by a crash
            try:
                with open(self._path(topic), encoding="utf-8") as f:
                    self.topics[topic] = json.load(f)
            except (OSError, ValueError) as e:
                # starting anyway would overwrite the file on the next publish
                sys.exit(f"cannot read {self._path(topic)}: {e}")
            count = len(self.topics[topic])
            self.log.info("loaded topic %s: %d messages", topic, count)


# --- the log ---------------------------------------------------------------

def make_logger(path):
    log = logging.getLogger("broker")
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s.%(msecs)03d  %(message)s", "%Y-%m-%d %H:%M:%S")
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(path, encoding="utf-8")):
        handler.setFormatter(fmt)
        log.addHandler(handler)
    return log


def log_line(log, client, action, topic, msg_id, result):
    """One line per request or delivery: time, client, action, topic, id, result."""
    log.info("%-26s %-11s %-12s %-6s %s",
             client, action, topic or "-", f"#{msg_id}" if msg_id else "-", result)
