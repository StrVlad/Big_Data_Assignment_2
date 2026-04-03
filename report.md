# Assignment 2 Report: Simple Search Engine using Hadoop MapReduce

## Methodology

### Repository structure

The solution follows the provided template. All runtime code lives under `app/` and is started from `app/app.sh`, which is the entrypoint executed by `docker compose up`.

### Dataset and preparation

The repository already contains a prepared sample corpus of plain-text Wikipedia articles in `app/data/`. The corpus contains 978 documents that follow the required naming format:

`<doc_id>_<doc_title>.txt`

Examples:

- `67227_A_Brief_History_of_Time.txt`
- `73670_A_Christmas_Carol.txt`

The preparation stage is implemented with PySpark RDD operations:

1. Local text files are copied into HDFS under `/data`.
2. `prepare_data.py` reads `/data/*.txt` with `wholeTextFiles`.
3. The script extracts document id, title, and text content from each file.
4. The text is normalized into a single line and written into HDFS as one partition at `/input/data`.

Each output line in `/input/data/part-00000` has the required schema:

`<doc_id>\t<doc_title>\t<doc_text>`

### Text processing

The shared tokenizer uses the regex:

`[A-Za-z0-9]+(?:['-][A-Za-z0-9]+)?`

Processing choices:

- lowercasing all terms
- plain token extraction only
- no stemming and no stop-word removal
- document titles are reconstructed from the required filename format

These choices keep the baseline search engine simple and deterministic.

### Indexer design

The indexer is implemented with Hadoop Streaming MapReduce and produces HDFS outputs under `/indexer`.

#### Pipeline 1

Files:

- `app/mapreduce/mapper1.py`
- `app/mapreduce/reducer1.py`

Input:

- `/input/data`

Output:

- `/indexer/pipeline1`

Responsibility:

- tokenize each document
- compute per-document term frequency
- compute document length

Output record types:

- `TERM_DOC <term> <doc_id> <tf>`
- `DOC_INFO <doc_id> <title> <doc_length>`

#### Pipeline 2

Files:

- `app/mapreduce/mapper2.py`
- `app/mapreduce/reducer2.py`

Input:

- `/indexer/pipeline1`

Output:

- `/indexer/pipeline2`

Responsibility:

- build the vocabulary
- build postings lists
- preserve document metadata

Output record types:

- `VOCAB <term> <df>`
- `POSTING <term> <doc_id> <tf>`
- `DOC_INFO <doc_id> <title> <doc_length>`

#### Pipeline 3

Files:

- `app/mapreduce/mapper3.py`
- `app/mapreduce/reducer3.py`

Input:

- `/indexer/pipeline2`

Output:

- `/indexer/pipeline3`

Responsibility:

- compute global BM25 statistics

Output record types:

- `META total_docs <N>`
- `META total_doc_length <sum_dl>`
- `META avg_doc_length <avg_dl>`

### Cassandra data model

The script `app/store_index.sh` runs `app.py`, which loads the HDFS index into Cassandra keyspace `search_engine`.

Tables:

- `documents(doc_id PRIMARY KEY, title, doc_length)`
- `vocabulary(term PRIMARY KEY, df)`
- `postings((term), doc_id, tf)`
- `meta(name PRIMARY KEY, value)`

Why this schema was chosen:

- `vocabulary` stores document frequency needed for IDF
- `postings` stores document-level term frequency for BM25
- `documents` stores document length and title for ranking and display
- `meta` stores collection-level BM25 statistics

### Ranker design

The ranker is implemented in `app/query.py` and launched by `app/search.sh` with `spark-submit` on YARN.

Workflow:

1. Read the query from command-line arguments.
2. Tokenize the query with the same tokenizer used for indexing.
3. Fetch query-term vocabulary rows and postings from Cassandra.
4. Fetch document metadata and collection metadata from Cassandra.
5. Parallelize candidate postings with Spark RDDs.
6. Compute BM25 contributions and aggregate scores by document id.
7. Return the top 10 ranked documents.

The implementation uses:

- `k1 = 1.5`
- `b = 0.75`

BM25 contribution per term:

`log(N / df) * ((k1 + 1) * tf) / (tf + k1 * ((1 - b) + b * dl / avg_dl))`

### Runtime scripts

- `start-services.sh`: starts HDFS, YARN, and the history server
- `prepare_data.sh`: prepares `/data` and `/input/data`
- `create_index.sh`: runs the three Hadoop streaming pipelines
- `store_index.sh`: loads index data into Cassandra
- `index.sh`: runs create and store end to end
- `search.sh`: runs the BM25 query application on YARN
- `add_to_index.sh`: bonus script to add a local document and rebuild the index

## Demonstration

### How to run

From the repository root:

```bash
docker compose up
```

The master container automatically:

1. starts Hadoop and YARN
2. installs Python dependencies
3. prepares the data
4. builds the index in HDFS
5. stores the index in Cassandra
6. runs example BM25 queries

### Successful indexing

Observed HDFS outputs from a successful run:

- `/input/data/part-00000`
- `/indexer/pipeline1/part-00000`
- `/indexer/pipeline2/part-00000`
- `/indexer/pipeline3/part-00000`

Observed Cassandra row counts from a successful run:

- `documents = 978`
- `vocabulary = 43399`
- `postings = 245453`
- `meta = 3`
![image1.png](image1.png)
### Query examples

#### Query: `black holes physics`

Top result:

- `67227    A Brief History of Time`

Reflection:

This result is expected because the article contains strong matches for all three query terms and is directly about cosmology, black holes, and physics.
![image2.png](image2.png)
#### Query: `christmas carol`

Top results:

1. `12212399    A Flintstones Christmas Carol`
2. `16456979    A Christmas Carol (1982 film)`
3. `7868751    A Christmas Carol (2006 film)`
4. `73670       A Christmas Carol`

Reflection:

The engine ranks exact title and content matches highly. Multiple versions of *A Christmas Carol* appear at the top, which is the expected behavior for a small lexical BM25 search engine.
![image3.png](image3.png)
#### Query: `dog`

Top results:

1. `23395144    A Dog Called Ego`
2. `34652840    A Dog in a Drawer`
3. `17488265    A Boy and His Dog (1946 film)`
4. `43781670    A Dog of Flanders (1935 film)`

Reflection:

The results are strongly title-driven because the corpus contains many documents with "dog" in the title or repeated in the text. This is consistent with the BM25 formulation used here.
![image4.png](image4.png)
## Conclusion

The final system implements the full pipeline:

- Hadoop MapReduce for indexing
- Cassandra for persistent storage
- Spark RDD for BM25 ranking
- shell scripts for full automation through Docker Compose

