#!/usr/bin/env python3
import argparse
import subprocess
import sys
import time

from cassandra.cluster import Cluster
from cassandra.query import BatchStatement


KEYSPACE = "search_engine"


def parse_args():
    parser = argparse.ArgumentParser(description="Load the Hadoop index into Cassandra.")
    parser.add_argument(
        "--index-path",
        default="/indexer/pipeline2/part-*",
        help="HDFS glob pointing to the pipeline 2 output.",
    )
    parser.add_argument(
        "--stats-path",
        default="/indexer/pipeline3/part-*",
        help="HDFS glob pointing to the pipeline 3 output.",
    )
    parser.add_argument(
        "--host",
        default="cassandra-server",
        help="Cassandra or ScyllaDB hostname.",
    )
    return parser.parse_args()


def run_hdfs_cat(path_pattern):
    result = subprocess.run(
        ["hdfs", "dfs", "-cat", path_pattern],
        check=True,
        capture_output=True,
        text=True,
    )
    return [line for line in result.stdout.splitlines() if line.strip()]


def parse_index_lines(lines):
    documents = []
    vocabulary = []
    postings = []

    for line in lines:
        parts = line.split("\t")
        record_type = parts[0]

        if record_type == "DOC_INFO" and len(parts) >= 4:
            doc_id, title, doc_length = parts[1], parts[2], int(parts[3])
            documents.append((doc_id, title, doc_length))
        elif record_type == "VOCAB" and len(parts) >= 3:
            term, df = parts[1], int(parts[2])
            vocabulary.append((term, df))
        elif record_type == "POSTING" and len(parts) >= 4:
            term, doc_id, tf = parts[1], parts[2], int(parts[3])
            postings.append((term, doc_id, tf))

    return documents, vocabulary, postings


def parse_meta_lines(lines):
    meta = {}
    for line in lines:
        parts = line.split("\t")
        if len(parts) >= 3 and parts[0] == "META":
            meta[parts[1]] = parts[2]
    return meta


def connect_with_retry(host, attempts=20, sleep_seconds=5):
    last_error = None
    for attempt in range(1, attempts + 1):
        try:
            cluster = Cluster([host])
            session = cluster.connect()
            session.execute("SELECT release_version FROM system.local")
            return cluster, session
        except Exception as exc:  # pragma: no cover - runtime protection
            last_error = exc
            print(
                f"Waiting for Cassandra/ScyllaDB ({attempt}/{attempts}): {exc}",
                file=sys.stderr,
            )
            time.sleep(sleep_seconds)
    raise last_error


def ensure_schema(session):
    session.execute(
        """
        CREATE KEYSPACE IF NOT EXISTS search_engine
        WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}
        """
    )

    session.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {KEYSPACE}.documents (
            doc_id text PRIMARY KEY,
            title text,
            doc_length int
        )
        """
    )
    session.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {KEYSPACE}.vocabulary (
            term text PRIMARY KEY,
            df int
        )
        """
    )
    session.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {KEYSPACE}.postings (
            term text,
            doc_id text,
            tf int,
            PRIMARY KEY ((term), doc_id)
        )
        """
    )
    session.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {KEYSPACE}.meta (
            name text PRIMARY KEY,
            value text
        )
        """
    )


def truncate_tables(session):
    session.execute(f"TRUNCATE {KEYSPACE}.documents")
    session.execute(f"TRUNCATE {KEYSPACE}.vocabulary")
    session.execute(f"TRUNCATE {KEYSPACE}.postings")
    session.execute(f"TRUNCATE {KEYSPACE}.meta")


def insert_documents(session, documents):
    statement = session.prepare(
        f"INSERT INTO {KEYSPACE}.documents (doc_id, title, doc_length) VALUES (?, ?, ?)"
    )
    batch = BatchStatement()
    batch_size = 0
    for row in documents:
        batch.add(statement, row)
        batch_size += 1
        if batch_size >= 200:
            session.execute(batch)
            batch = BatchStatement()
            batch_size = 0
    if batch_size > 0:
        session.execute(batch)


def insert_vocabulary(session, vocabulary):
    statement = session.prepare(
        f"INSERT INTO {KEYSPACE}.vocabulary (term, df) VALUES (?, ?)"
    )
    batch = BatchStatement()
    batch_size = 0
    for row in vocabulary:
        batch.add(statement, row)
        batch_size += 1
        if batch_size >= 200:
            session.execute(batch)
            batch = BatchStatement()
            batch_size = 0
    if batch_size > 0:
        session.execute(batch)


def insert_postings(session, postings):
    statement = session.prepare(
        f"INSERT INTO {KEYSPACE}.postings (term, doc_id, tf) VALUES (?, ?, ?)"
    )
    batch = BatchStatement()
    batch_size = 0
    for row in postings:
        batch.add(statement, row)
        batch_size += 1
        if batch_size >= 200:
            session.execute(batch)
            batch = BatchStatement()
            batch_size = 0
    if batch_size > 0:
        session.execute(batch)


def insert_meta(session, meta):
    statement = session.prepare(
        f"INSERT INTO {KEYSPACE}.meta (name, value) VALUES (?, ?)"
    )
    batch = BatchStatement()
    batch_size = 0
    for name, value in meta.items():
        batch.add(statement, (name, str(value)))
        batch_size += 1
    if batch_size > 0:
        session.execute(batch)


def main():
    args = parse_args()

    index_lines = run_hdfs_cat(args.index_path)
    stats_lines = run_hdfs_cat(args.stats_path)
    documents, vocabulary, postings = parse_index_lines(index_lines)
    meta = parse_meta_lines(stats_lines)

    if not documents or not vocabulary:
        raise RuntimeError("No index data was found in HDFS. Run create_index.sh first.")

    cluster, session = connect_with_retry(args.host)
    try:
        ensure_schema(session)
        truncate_tables(session)
        insert_documents(session, documents)
        insert_vocabulary(session, vocabulary)
        insert_postings(session, postings)
        insert_meta(session, meta)
    finally:
        cluster.shutdown()

    print(
        "Loaded index into Cassandra:",
        f"documents={len(documents)}",
        f"terms={len(vocabulary)}",
        f"postings={len(postings)}",
        f"meta={len(meta)}",
    )


if __name__ == "__main__":
    main()
