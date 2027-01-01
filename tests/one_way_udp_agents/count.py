# Project:   dfe-receiver
# File:      tests/one_way_udp_agents/count.py
# Purpose:   Count one arm's records and their repeats
# Language:  Python
#
# License:   BUSL-1.1
# Copyright: (c) 2026 HYPERI PTY LIMITED

"""Prints `<lines> <starts> <repeated>` for the records on stdin: one arm's distinct lines, the
distinct start records of every arm so far, and how many of either came again. Exits 1 on a record
that is neither."""

import json
import re
import sys
from collections import Counter

line = re.compile(r"\b(\w+) a=\d+ n=\d+ end")
lines: Counter[str] = Counter()
starts: Counter[str] = Counter()
for text in sys.stdin:
    if not (found := line.search(text)):
        record = json.loads(text)
        if record["source"] != {"type": "agent", "name": "start"}:
            sys.exit(f"neither a line nor a start record: {text[:200]}")
        starts[record["id"]] += 1
    elif found[1] == sys.argv[1]:
        lines[found[0]] += 1
print(
    len(lines), len(starts), lines.total() + starts.total() - len(lines) - len(starts)
)
