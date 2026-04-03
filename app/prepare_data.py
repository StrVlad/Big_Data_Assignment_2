#!/usr/bin/env python3
import argparse
import os

from pyspark.sql import SparkSession

from ir_utils import build_doc_filename, normalize_text, parse_doc_filename


def parse_args():
    parser = argparse.ArgumentParser(description="Prepare data for the Hadoop indexer.")
    parser.add_argument(
        "--input",
        default="/data",
        help="HDFS directory containing <doc_id>_<doc_title>.txt files.",
    )
    parser.add_argument(
        "--output",
        default="/input/data",
        help="HDFS output directory for the single-partition TSV dataset.",
    )
    parser.add_argument(
        "--parquet",
        default=None,
        help="Optional parquet file in HDFS or local FS used to generate local documents.",
    )
    parser.add_argument(
        "--local-data-dir",
        default="data",
        help="Local directory where generated text documents are written.",
    )
    parser.add_argument(
        "--sample-size",
        type=int,
        default=1000,
        help="Number of documents to extract when --parquet is used.",
    )
    parser.add_argument(
        "--generate-docs",
        action="store_true",
        help="Generate local text documents from a parquet file before HDFS preparation.",
    )
    return parser.parse_args()


def generate_docs_from_parquet(spark, parquet_path, local_data_dir, sample_size):
    os.makedirs(local_data_dir, exist_ok=True)

    df = spark.read.parquet(parquet_path).select("id", "title", "text")
    sampled_rows = df.sample(
        withReplacement=False,
        fraction=min(1.0, float(sample_size) / max(df.count(), 1)),
        seed=0,
    ).limit(sample_size)

    for row in sampled_rows.toLocalIterator():
        filename = build_doc_filename(row["id"], row["title"])
        file_path = os.path.join(local_data_dir, filename)
        with open(file_path, "w", encoding="utf-8") as handle:
            handle.write(row["text"] or "")


def prepare_hdfs_input(spark, input_dir, output_dir):
    sc = spark.sparkContext
    source_glob = f"{input_dir.rstrip('/')}/*.txt"

    documents = (
        sc.wholeTextFiles(source_glob)
        .map(lambda item: (parse_doc_filename(item[0]), normalize_text(item[1])))
        .filter(lambda item: bool(item[0][0]) and bool(item[0][1]) and bool(item[1]))
        .map(lambda item: "\t".join([item[0][0], item[0][1], item[1]]))
        .coalesce(1)
    )

    documents.saveAsTextFile(output_dir)


def main():
    args = parse_args()

    spark = (
        SparkSession.builder.appName("assignment2-prepare-data")
        .config("spark.sql.parquet.enableVectorizedReader", "true")
        .getOrCreate()
    )

    if args.generate_docs:
        if not args.parquet:
            raise ValueError("--parquet is required when --generate-docs is used")
        generate_docs_from_parquet(
            spark=spark,
            parquet_path=args.parquet,
            local_data_dir=args.local_data_dir,
            sample_size=args.sample_size,
        )
    else:
        prepare_hdfs_input(spark, args.input, args.output)

    spark.stop()


if __name__ == "__main__":
    main()
