#!/usr/bin/env python3
import sys


current_term = None
current_doc_id = None
current_count = 0


def flush_term():
    global current_term, current_doc_id, current_count
    if current_term is not None and current_doc_id is not None:
        print(f"TERM_DOC\t{current_term}\t{current_doc_id}\t{current_count}")
    current_term = None
    current_doc_id = None
    current_count = 0


for raw_line in sys.stdin:
    line = raw_line.rstrip("\n")
    if not line:
        continue

    parts = line.split("\t")
    record_type = parts[0]

    if record_type == "DOC_INFO" and len(parts) >= 4:
        flush_term()
        print(line)
        continue

    if record_type != "TERM_DOC" or len(parts) < 4:
        continue

    term = parts[1]
    doc_id = parts[2]
    value = int(parts[3])

    if term == current_term and doc_id == current_doc_id:
        current_count += value
    else:
        flush_term()
        current_term = term
        current_doc_id = doc_id
        current_count = value


flush_term()
