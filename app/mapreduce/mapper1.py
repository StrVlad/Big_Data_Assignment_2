#!/usr/bin/env python3
import sys

from collections import Counter


def tokenize(text):
    import re

    return re.findall(r"[A-Za-z0-9]+(?:['-][A-Za-z0-9]+)?", text.lower())


for raw_line in sys.stdin:
    line = raw_line.rstrip("\n")
    if not line:
        continue

    parts = line.split("\t", 2)
    if len(parts) != 3:
        continue

    doc_id, title, text = parts
    tokens = tokenize(text)
    if not tokens:
        continue

    counts = Counter(tokens)
    for term, tf in counts.items():
        print(f"TERM_DOC\t{term}\t{doc_id}\t{tf}")

    print(f"DOC_INFO\t{doc_id}\t{title}\t{len(tokens)}")
