#!/usr/bin/env python3
import sys


current_term = None
current_postings = []


def flush_term():
    global current_term, current_postings
    if current_term is not None:
        print(f"VOCAB\t{current_term}\t{len(current_postings)}")
        for doc_id, tf in current_postings:
            print(f"POSTING\t{current_term}\t{doc_id}\t{tf}")
    current_term = None
    current_postings = []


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
    tf = int(parts[3])

    if current_term == term:
        current_postings.append((doc_id, tf))
    else:
        flush_term()
        current_term = term
        current_postings = [(doc_id, tf)]


flush_term()
