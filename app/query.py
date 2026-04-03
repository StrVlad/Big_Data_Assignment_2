#!/usr/bin/env python3
import math
import sys
import time

from cassandra.cluster import Cluster
from pyspark.sql import SparkSession

from ir_utils import tokenize


KEYSPACE = "search_engine"
K1 = 1.5
B = 0.75


def read_query():
    cli_query = " ".join(sys.argv[1:]).strip()
    if cli_query:
        return cli_query
    return sys.stdin.read().strip()


def connect_with_retry(host="cassandra-server", attempts=20, sleep_seconds=5):
    last_error = None
    for attempt in range(1, attempts + 1):
        try:
            cluster = Cluster([host])
            session = cluster.connect(KEYSPACE)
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


def fetch_meta(session):
    rows = session.execute("SELECT name, value FROM meta")
    meta = {row.name: row.value for row in rows}
    total_docs = int(float(meta.get("total_docs", 0)))
    avg_doc_length = float(meta.get("avg_doc_length", 0.0))
    return total_docs, avg_doc_length


def fetch_documents(session):
    rows = session.execute("SELECT doc_id, title, doc_length FROM documents")
    return {
        row.doc_id: {"title": row.title, "doc_length": int(row.doc_length)}
        for row in rows
    }


def fetch_candidate_postings(session, query_terms):
    vocab_statement = session.prepare("SELECT df FROM vocabulary WHERE term = ?")
    postings_statement = session.prepare("SELECT doc_id, tf FROM postings WHERE term = ?")

    candidate_postings = []
    matched_terms = []
    for term in query_terms:
        vocab_row = session.execute(vocab_statement, [term]).one()
        if vocab_row is None:
            continue

        matched_terms.append(term)
        df = int(vocab_row.df)
        for posting in session.execute(postings_statement, [term]):
            candidate_postings.append((term, posting.doc_id, int(posting.tf), df))

    return matched_terms, candidate_postings


def bm25_contribution(record, docs, total_docs, avg_doc_length):
    term, doc_id, tf, df = record
    doc_info = docs.get(doc_id)
    if not doc_info or total_docs <= 0 or avg_doc_length <= 0 or df <= 0 or tf <= 0:
        return None

    doc_length = doc_info["doc_length"]
    idf = math.log(float(total_docs) / float(df))
    denominator = tf + K1 * ((1.0 - B) + B * float(doc_length) / float(avg_doc_length))
    score = idf * ((K1 + 1.0) * tf) / denominator
    return doc_id, score


def main():
    query_text = read_query()
    query_terms = sorted(set(tokenize(query_text)))

    if not query_terms:
        print("No valid query terms were provided.")
        return

    cluster, session = connect_with_retry()
    try:
        total_docs, avg_doc_length = fetch_meta(session)
        documents = fetch_documents(session)
        matched_terms, postings = fetch_candidate_postings(session, query_terms)
    finally:
        cluster.shutdown()

    if not postings:
        print(f"Query: {query_text}")
        print("No matching documents found.")
        return

    spark = SparkSession.builder.appName("assignment2-search").getOrCreate()
    sc = spark.sparkContext
    documents_broadcast = sc.broadcast(documents)

    scores = (
        sc.parallelize(postings, numSlices=max(1, min(len(postings), sc.defaultParallelism)))
        .map(lambda record: bm25_contribution(record, documents_broadcast.value, total_docs, avg_doc_length))
        .filter(lambda item: item is not None)
        .reduceByKey(lambda left, right: left + right)
        .map(lambda item: (item[0], item[1], documents_broadcast.value[item[0]]["title"]))
        .takeOrdered(10, key=lambda item: (-item[1], item[2], item[0]))
    )

    print(f"Query: {query_text}")
    print(f"Matched terms: {' '.join(matched_terms)}")
    for rank, (doc_id, score, title) in enumerate(scores, start=1):
        print(f"{rank}\t{doc_id}\t{title}\t{score:.6f}")

    spark.stop()


if __name__ == "__main__":
    main()
