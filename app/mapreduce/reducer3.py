#!/usr/bin/env python3
import sys


total_docs = 0
total_doc_length = 0

for raw_line in sys.stdin:
    line = raw_line.rstrip("\n")
    if not line:
        continue

    parts = line.split("\t")
    if parts[0] != "META" or len(parts) < 3:
        continue

    total_docs += int(parts[1])
    total_doc_length += int(parts[2])

avg_doc_length = (float(total_doc_length) / float(total_docs)) if total_docs else 0.0

print(f"META\ttotal_docs\t{total_docs}")
print(f"META\ttotal_doc_length\t{total_doc_length}")
print(f"META\tavg_doc_length\t{avg_doc_length:.6f}")
