# Ionize

If you physically ionize ozone you can make it spark.


## Abstract

An Apache Ozone cluster (scm, om, recon and 3 datanodes) that stores the
goodreads dataset with replication factor 3, and an Apache Spark cluster
(a master and 3 workers) that reads it from Ozone through the `ofs://` file
system and, using `RDD` primitives, computes the graph between authors and
reviewers (`./run-graph`; results in the Results section). The queries of
the assignment are served as jobs by a small REST API with a static webapp
on top (`ionize-api`, port 8000).


## Assignment

> - Set up an Apache Ozone cluster (ideally 3 nodes)
> - Set up an Apache Spark cluster (ideally 3 nodes)
> - Data: https://github.com/wisaaco/goodreads_etl_pipeline
> - Using `RDD` primitives, generate (and save) the resulting graph between authors and
>   reviewers. Regarding the graph structure:
>   - What is the distribution of reviewers per author?
>   - How many reviews does an author have?
>   - What recommendation would you give to a user who has 2* common edges with another?
> - Deliverable: Repository + report (notebook, doc, PDF, etc.)
> - In case of AI use, I want your AI prompts.


## Setup

Tested on Debian 13 with Docker 29.x and the compose plugin. The stack is
sized for a laptop: it idles around 3 GB of RAM and peaks around 4.5 GB
while a small job runs, and every container has a hard memory cap so it can
never eat the host. Disk-wise, the cluster data lives inside the repository
(`./data`), so leave a few GB free where you clone it: Ozone refuses to
write on filesystems with less than ~2% free and wants room for its
containers.

    git clone https://github.com/uib-gin3/sac-ionize
    cd sac-ionize

The first start pulls `apache/ozone:2.2.2` and `apache/spark:4.3.0` (~1.7
GB of images) and builds the Spark image on top, adding the Ozone
connector (plus a jupyter variant for the notebook service).


## Usage

### Start

    docker compose up -d --build    # plain up -d after the first build

14 services (the one-shot `data-init` exits 0 by design):

    docker compose ps

Watch: SCM http://localhost:9876, OM http://localhost:9874, Recon
http://localhost:9888, Spark master http://localhost:8080 (workers at
8081, 8082 and 8083), Jupyter http://localhost:8888, the spark engine
http://localhost:8000 and the bash engine http://localhost:8001 (the last
three, localhost only).

The cluster becomes writable when SCM leaves safe mode: the 3 datanodes
register and the first RATIS/THREE pipeline opens (~1 minute; `./load-dataset`
fails politely meanwhile, just retry).

### Load the dataset into Ozone

    ./load-dataset

It execs into the om container (the dataset is mounted read-only at
`/dataset`) and ends listing `ofs://om/goodreads/dataset`: the 4 CSVs, each
with 3 replicas (one per datanode). It is re-runnable (volume and bucket
are created when missing, keys are overwritten) and takes volume and bucket
as parameters:

    ./load-dataset other-volume other-bucket

Or manually, to see the Ozone shell at work:

    docker compose exec om ozone sh volume create goodreads
    docker compose exec om ozone sh bucket create goodreads/dataset
    docker compose exec om ozone fs -put /dataset/*.csv ofs://om/goodreads/dataset/

Besides the 4 dataset CSVs it also loads `extra/reviews-extra.csv` (6
synthetic reviews; why: see the Results, question 3) into the sibling bucket
`ofs://om/goodreads/dataset-extra`, so the dataset bucket stays pristine.

### The author–reviewer graph (the assignment)

One command runs the whole pipeline:

    ./run-graph

It re-loads the dataset (idempotent), `spark-submit`s
`graph/author_reviewer_graph.py` on the 3-executor cluster — pure `RDD`
primitives, no DataFrames — and fetches the small outputs into
`graph/results/`. The job builds the bipartite author–reviewer graph from
`reviews.csv` (an edge `(author, user)` per review, `distinct()` for the
graph, weights for the review counts) and saves, with replication 3:

| key under `ofs://om/goodreads/graph/` | contents |
|---|---|
| `edges` | the graph: 114 distinct `(author, user)` edges with their review count |
| `edges_extra` | the augmented graph (raw + synthetic, 120 edges), used for question 3 |
| `adjacency` | adjacency list: author → its reviewers |
| `reviewers_per_author` + `_distribution` | question 1 |
| `reviews_per_author` + `_distribution` | question 2 |
| `common_pairs_pure`, `common_pairs_augmented` | user pairs by number of common edges (raw and augmented) |
| `recommendations` | question 3: pairs with ≥ 2 common edges and what to recommend each user |

The answers and tables are in the Results section below. Extra
`spark-submit` arguments are forwarded to the job: `./run-graph --k 3`
recommends for pairs sharing 3+ common edges.

### Notebook

The same analysis, cell by cell, to play interactively:
`docker compose up -d` brings `spark-notebook` (the Spark image plus
jupyter and matplotlib) at http://localhost:8888 — bound to 127.0.0.1, no
token (lab machine). Open `graph/author_reviewer_graph.ipynb`: the driver
runs inside the notebook container, the executors on the 3 workers, and the
kernel is a plain `pyspark` session on `spark://spark-master:7077`. It was
executed headlessly with `jupyter nbconvert --execute` so it ships with its
outputs. Files the notebook saves into `./graph` land root-owned (the
service runs as root to be able to write the bind mount): `chown` if you
care.

### REST API + webapp

The queries of the assignment, served as a web application would use them.
`ionize-api` (bottle, `api/app.py`, port 8000) serves the static page and a
JSON API over the *precomputed* RDD results; `ionize-api-bash`
(`api/bash_api.py`, port 8001) answers the same queries computing them
live with bash tools. `./run-graph` once, and `http://localhost:8000` is
the app: the pickers themselves are query results (authors with more than
N reviews; users sharing K or more common edges), then pick an author and
see how many reviews it has or its ratings chart, pick a verified user
and get its recommendations — every answer carries its timing, and the
engine selector (spark vs bash) lets you feel the difference. The styling
is the corporate identity of the University of the Balearic Islands
(institutional blue Pantone 300C, as in the BSAI portal) on plain white.

Both engines answer directly — the expensive graph work is batch, so the
APIs are thin, stateless and fast (no queue, no polling: those lived in
the first design and are documented in PROMPT.md; they would return for
genuinely expensive live queries):

    curl -s -X POST localhost:8000/query \
        -H 'Content-Type: application/json' \
        -d '{"query": "reviews_of_author", "param": "17168715"}'
    # 200 {"query": "reviews_of_author",
    #      "result": {"reviews": 39, "distinct_reviewers": 1, ...},
    #      "timing": {"compute_ms": 0, "total_ms": 1}}

| endpoint | what |
|---|---|
| `GET /health` | plain text: graph size (spark) or live counts (bash) |
| `GET /authors`, `GET /users` | static pickers (ids + names from the dataset CSVs) |
| `POST /query` | answer a query directly: one of those below |
| `OPTIONS /query` | CORS preflight (bash engine; the page at :8000 calls :8001) |

The queries, all jobs:

| query | param | what |
|---|---|---|
| `reviews_of_author` | `author_id` | Q2, parameterized: the review count (+ distinct reviewers) |
| `reviewers_of_author` | `author_id` | Q1 for one author: its reviewers with names |
| `ratings_of_author` | `author_id` | the 0–5★ histogram of its reviews next to the graph-wide one (the webapp chart: Dav Pilkey is 12×1★+12×5★, most authors are 5★ walls) |
| `authors_with_reviews_over` | `n` (default 2) | query-driven author picker: authors with more than n reviews, counts included — with n=2 all 112 qualify (min is 9); n=30 leaves just Alexandra Noir's 39 |
| `reviewers_distribution` | — | Q1: the reviewers-per-author histogram + stats |
| `users_with_common_edges` | `k` (default 2, ≥ per the assignment's "2*") | query-driven user picker: users appearing in qualifying pairs with their pair counts (k=2 → 4 users; k=3 → empty, honestly) |
| `recommendations_for_user` | `user_id` | Q3, parameterized: the qualifying pairs and what to recommend this user, with the display names of the other users and of the recommended authors |

Every answer is timed (`compute_ms`, the real request handling time) so
the page shows not just the result but what it cost — and with the engine
selector, what each engine costs. On real data with expensive live
queries, this is where the job pattern (queue + poll, PROMPT.md
interaction 7) would come back: Spark's own scheduler would be the queue
and the API a thin asynchronous façade over it.

Smoke test both engines — the assertions are identical, the timings are
the comparison (spark serves precomputed results in ~1 ms, bash computes
live with awk in ~5-85 ms):

    ./api-test        # spark engine, http://127.0.0.1:8000
    ./api-test-bash   # bash engine, http://127.0.0.1:8001

### Spark

    docker compose exec spark-master /opt/spark/bin/pyspark --master spark://spark-master:7077
    >>> rdd = sc.textFile("ofs://om/goodreads/dataset/reviews.csv")
    >>> rdd.count()

With `fs.defaultFS` pointed at `ofs://om` in the image, plain paths work
too: `sc.textFile("/goodreads/dataset/reviews.csv")`.

### Stop

    docker compose down                  # data survives in ./data
    docker compose up -d                 # back in under a minute, dataset intact
    docker compose down && rm -rf data   # full reset


## Results

The report. Numbers produced by `./run-graph` (1651 reviews parsed; every
count below was also cross-checked offline). Files:
`graph/results/*.txt`, saved in Ozone under `ofs://om/goodreads/graph/`.

### The graph

`reviews.csv` yields 114 distinct `(author, user)` edges over 112 authors
and 107 users: 1651 reviews but only 114 edges, because this sample is
author-centric — almost every user reviews several books of a single author
(103 of the 107 users have exactly 1 author in their neighbourhood). The
graph (edge list with weights, and the author → reviewers adjacency list)
is saved in Ozone; the raw user→books `reviews.csv` keeps the multiplicity.

### Q1 — distribution of reviewers per author

Distinct users connected to each author, over the 112 authors:

| distinct reviewers of an author | authors |
|---|---|
| 1 | 110 |
| 2 | 2 |

min 1, median 1, mean 1.02, max 2. Only author `33280` (reviewers
`5766440`, `6871301`) and author `13531492` (reviewers `40887045`,
`61120478`) have 2 reviewers; nobody has 3. The distribution is degenerate
for the same reason the edge count is small: users stick to one author.

### Q2 — how many reviews does an author have

Reviews (edges with multiplicity) per author:

| reviews | authors |
|---|---|
| 9 | 17 |
| 11 | 26 |
| 12 | 24 |
| 19 | 19 |
| 20 | 19 |
| 22 | 1 |
| 23 | 1 |
| 24 | 3 |
| 27 | 1 |
| 39 | 1 |

min 9, median 12, mean 14.74 (1651/112), max 39 (author `17168715`, with
reviewer `97378525` alone contributing 11 of them). Every author receives
reviews, none is orphaned.

### Q3 — recommendation for a user with 2\* common edges with another

The rule: two users have a *common edge* when both are connected to the
same author (common neighbours in the bipartite graph). For a user U with 2
or more common edges with user V, the graph itself gives the
recommendation — **collaborative filtering on the graph**: recommend U the
authors V is connected to and U is not (the symmetric difference of their
neighbourhoods), and vice versa. Users who share 2+ common edges read the
same authors; the rest of what each reads is the best signal for the other.

On the raw dataset **no pair qualifies**: the maximum number of common
edges between two users is 1 (2 pairs, `5766440 & 6871301` and
`40887045 & 61120478`), and in both cases both users only know that one
author, so even the symmetric difference is empty. The sample is too
author-centric for the question to fire — so the data was altered the
minimal way the question asks for: `extra/reviews-extra.csv` (generated by
`extra/make-reviews-extra.py`, clearly synthetic: review ids
`9000000000+`, fixed text) adds 6 reviews between existing users and
existing authors (real `book_id`s from `book.csv`), creating pairs with
exactly 2 common edges and non-empty symmetric differences. The augmented
graph (120 edges) is saved next to the pure one (`edges_extra`), and the
recommendations over it:

| user A | user B | common edges | recommend to A | recommend to B |
|---|---|---|---|---|
| 108765121 | 5766440 | 2 | 33280 | 19790984 |
| 108765121 | 6871301 | 2 | 33280 | 25864 |
| 108765121 | 85788912 | 2 | 18117205 | 585 |
| 5766440 | 6871301 | 2 | 19790984 | 25864 |

E.g. `108765121` and `85788912` both read authors `25864` and `19790984`;
`108765121` does not know `85788912`'s author `18117205` → recommend it
(and `585` the other way). The threshold is a parameter: `./run-graph
--k 3`.


## Design decisions

Official images, one Ozone role per container: scm (block management), om
(namespace) and recon (monitoring) form the control plane, and datanode1-3
are the 3 Ozone nodes storing data with replication factor 3.

Configuration is environment driven (`OZONE-SITE.XML_*`), the official
ozone-docker compose pattern, plus the runner's startup helpers (`ENSURE_*`,
`WAITFOR`) to order scm → om → recon deterministically.

Spark reaches Ozone through the `ozone-filesystem-hadoop3` jar (versions
matched to the cluster) and a `core-site.xml` baked into a small Dockerfile
on top of `apache/spark:4.3.0`; `fs.defaultFS=ofs://om` so plain paths work.
The dataset is mounted read-only where it gets loaded from (om) and where
the RDD work happens (the spark containers).

The cluster data lives in `./data`, bind-mounted relative to the compose
file, so the repository is portable: clone it anywhere and the data follows
(and is visible with a plain `ls data/dn1`). A one-shot `data-init` service
leaves it owned by uid 1000, the hadoop user of the Ozone containers,
whoever clones it.

Datanodes register by hostname instead of container IP
(`hdds.datanode.use.datanode.hostname=true`): ratis persists the peer
addresses of its pipelines and docker churns IPs on every boot, which
orphaned them (we hit exactly that; see Observations).

The graph job (`graph/author_reviewer_graph.py`) is pure RDD primitives —
`map`/`filter`/`distinct`/`groupByKey`/`reduceByKey`/`join`/`flatMap` — and
parses the CSV with Python's `csv` reader inside `map` (the review text
column has quoted commas). `saveAsTextFile` refuses existing directories,
so the job deletes `ofs://om/goodreads/graph/` first and is re-runnable;
outputs are `coalesce(1)` (tiny data) so each one is a single `part-00000`.

The `spark-notebook` service reuses the same Spark image base plus jupyter
and matplotlib, in its own `Dockerfile.notebook` so the master/workers do
not carry them. It runs as root only because `./graph` is a bind mount
owned by whoever cloned the repo; the port is localhost-only and tokenless.

The API (`ionize-api`) reads the *batch* results the RDD job fetched into
`./graph/results` (plus author/user names from the dataset CSVs): the
expensive graph work stays batch, the API serves what the batch produced
in ~1 ms. The first design answered queries as jobs (bounded Redis queue,
`202` + poll, backpressure) — the right pattern for expensive live
queries, kept in PROMPT.md history — but with precomputed results and no
simulation it only added moving parts, so both engines now answer
directly and statelessly. That made the engine comparison possible and
honest: `ionize-api-bash` (`api/bash_api.py`) answers the *same* queries
with the *same* result shapes, computing them live from the raw CSVs with
bash tools — `cut`/`awk`/`sort`/`uniq` pipelines (gawk with `FPAT`, quote
aware, for everything after the review-text column), the recommendation
machinery (edges → per-author user pairs → `sort | uniq -c` → ≥k →
symmetric difference) in awk, python only as glue (subprocess, names,
JSON). It needs no Ozone and no Spark: the raw CSVs are read-only mounts.
On real data, per-click the batch-façade still beats live awk for big
data — but at this size the shell wins on simplicity, and the timings
tell the story.

The webapp (`web/index.html`, single file, no frameworks, no CDN) is where
the pickers stop being static lists: "authors with more than N reviews"
and "users sharing K or more common edges" are themselves queries whose
results populate the selects, so every option the user picks is a
verified answer with its count next to it. The ratings chart exists
because the global reviewers-per-author histogram never changes: the
per-author 0–5★ distribution (new `ratings_per_author`/`ratings_distribution`
outputs of the RDD job, with the graph-wide one as reference) is different
for every author. The CSS is the UIB corporate identity — institutional
blue Pantone 300C `#0065bd`, border `#c0d3fd`, "UIB sans" — taken from the
BSAI portal stylesheet, simplified to plain white surfaces (light only,
no dark theme, no toggle); the canvas charts read the CSS variables.

Sized for a 16 GB laptop: `OZONE_HEAPSIZE` 1 GB per Ozone role, 512 MB
Spark daemons, 512 MB driver/executors, and `mem_limit` = `memswap_limit`
per container, so a hungry container is OOM-killed instead of filling swap.
Absolute ceiling ~13.5 GB; real usage far below (see Observations).


## Observations

`docker stats` on the real run, idle → while the count smoke test runs:

    container          limit    idle        job
    scm                1.5GiB   ~330 MiB    ~330 MiB
    om                 1.5GiB   ~340 MiB    ~335 MiB
    recon              768MiB   ~340 MiB    ~335 MiB
    datanode1-3        1.5GiB   ~360-380    ~355-365
    spark-master       768MiB   ~200 MiB    ~205 MiB
    spark-worker-1-3   1.5GiB   ~195-215    ~570-620

Total: ~3 GB idle, ~4.5 GB with the 3 executors (512 MB, 2 cores each) up —
the caps stay far away. The worker spike is the executor JVM plus its 3
Python workers.

The first write after a boot waits for SCM safe mode: with the 15 s
pipeline creation interval (2 min by default) the cluster is writable in
under a minute, and a restart with data present reopens the pipelines in
~45 s. Counting `reviews.csv` over `ofs://` from pyspark returns 1652
lines: 1651 reviews plus the header.

One trap worth keeping: the ozone jar `ADD`ed into the Spark image lands
root-owned with mode 600, and the JVM silently skips unreadable jars on a
wildcard classpath — `RootedOzoneFileSystem` not found until `chmod 0644`.

`./api-test` and `./api-test-bash` on the real run, same assertions, both
"all good": the spark engine answers its ten checks with `compute 0 ms`
(reading a precomputed file plus JSON), the bash engine with `compute
5-85 ms` of real awk (the recommendation machinery, with its pair
expansion and symmetric difference, is the expensive one at ~35-85 ms).
That is the whole lesson: the cluster work is worth it as a batch, not as
a query service — and at this data size, awk is a perfectly good query
engine.


## AI usage

The used prompts can be found in PROMPT.md

### Models & tools

- MiMo-V2.6-Flash (opencode): Assignment translation
- GLM-5.3-Flash (opencode): docker compose for the Ozone + Spark clusters,
  the Spark image with the Ozone connector, load-dataset and README
  (interactions 2-5 of PROMPT.md).
- GLM-5.3-Flash (opencode): the RDD graph job, run-graph, the synthetic
  extra reviews, the notebook and the Results section
  (interaction 6 of PROMPT.md).
- GLM-5.3-Flash (opencode): the REST API + webapp over the graph results
  (ionize-api, the Redis job queue, api-test) and the notebook's Q1.1 +
  cell timings (interactions 7-8 of PROMPT.md).
- GLM-5.3-Flash (opencode): the query-driven pickers, the per-author
  ratings chart (new RDD outputs), and the UIB corporate styling
  (interactions 9-10 of PROMPT.md).
- GLM-5.3-Flash (opencode): the simplification to direct answers (queue
  removed) and the bash engine with the engine selector
  (interactions 11-18 of PROMPT.md, mostly 18).
