"""Task 3: publishing needs a token. Used by both brokers.

The tokens file is a JSON list:

    [ {"token": "...", "publisher": "teacher", "topics": ["grades", "news"]}, ... ]
"""
import json
import sys


class NotAuthenticated(Exception):
    """No token, or a token we do not know.  HTTP 401 / gRPC UNAUTHENTICATED"""


class NotAllowed(Exception):
    """A good token, but not for this topic.  HTTP 403 / gRPC PERMISSION_DENIED"""


def bearer_token(value):
    """'Bearer abc' -> 'abc'. None if the value is missing or not a Bearer one."""
    if not value:
        return None
    scheme, _, token = value.partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        return None
    return token.strip()


class Tokens:
    def __init__(self, path):
        try:
            with open(path, encoding="utf-8") as f:
                entries = json.load(f)
            self.by_token = {}
            for e in entries:
                self.by_token[e["token"]] = (e["publisher"], set(e["topics"]))
        except (OSError, ValueError, KeyError, TypeError) as e:
            sys.exit(f"cannot read the tokens file {path}: {e!r}")

    def check(self, token, topic):
        """Returns the name of the publisher, or raises one of the two errors."""
        if token is None:
            raise NotAuthenticated("a token is needed to publish")
        if token not in self.by_token:
            raise NotAuthenticated("unknown token")
        publisher, topics = self.by_token[token]
        if topic not in topics:
            raise NotAllowed(f"{publisher} may not publish to '{topic}'")
        return publisher
