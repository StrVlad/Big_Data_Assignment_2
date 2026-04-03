#!/usr/bin/env python3
import sys


for raw_line in sys.stdin:
    line = raw_line.rstrip("\n")
    if not line:
        continue

    parts = line.split("\t")
    if parts[0] == "DOC_INFO" and len(parts) >= 4:
        print(f"META\t1\t{parts[3]}")
