"""Part 1: prints the topics of the broker (GET /topics).

    python topics_http.py localhost:8080
"""
import json
import sys
from urllib.request import urlopen

from publisher_http import base_url

if len(sys.argv) != 2:
    sys.exit(__doc__)
with urlopen(base_url(sys.argv[1]) + "/topics", timeout=10) as resp:
    topics = json.load(resp)["topics"]
print(f"{'topic':<20} {'messages':>8} {'subscribers':>11}")
for t in topics:
    print(f"{t['topic']:<20} {t['size']:>8} {t['subscribers']:>11}")
