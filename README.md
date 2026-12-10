# Ionize

If you physically ionize ozone you can make it spark.


## Abstract

An Apache Ozone cluster that stores the goodreads dataset coupled with an
Apache Spark cluster that reads it from Ozone and, using `RDD` primitives,
computes the graph to answer several queries.
Also developed a little API to expose the queries to a simple web application
and compare it with another API that parses the CSVs with bash commands.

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

The first start pulls `apache/ozone` and `apache/spark` (~1.7
GB of images) and builds the Spark image on top, adding the Ozone
connector, plus a jupyter variant for the notebook service and the APIs
for the web application.


## Architecture

One Ozone cluster stores the data, one Spark cluster computes the graph
as a batch, and two stateless APIs serve it — everything on a laptop,
everything in one compose file.

```
                +------------------------------------+
                |            the browser             |
                |   webapp :8000     notebook :8888  |
                +---------+------------------+-------+
                          |                  |
      +-------------------v-----------+  +---v-----------------------+
      | ionize-api            :8000   |  | spark-notebook   :8888    |
      | static webapp + spark engine: |  | jupyter + matplotlib; the |
      | the batch results loaded in   |  | notebook kernel is the    |
      | memory (~1 ms answers)        |  | driver, client mode       |
      +---------+---------------------+  +---+-----------------------+
                |                            | spark://
                | results                    v
                | in memory         +------------------------------+
                |                   | Spark cluster         :7077  |
                |                   | master + worker-1..3         |
                |                   | (2 cores, 512 MB executors   |
                |                   |  each)                       |
                |                   +---------+--------------------+
                | fetch (ozone fs -cat)      | RDD job, ofs://
                v                            v
      +-----------------------+   +---------------------------------+
      | ./graph/results       |   | Ozone cluster                   |
      | the materialized      |   | scm :9876 - om :9874 -          |
      | graph: edges,         |   | recon :9888                     |
      | adjacency, counts,    |   | datanode-1 - -2 - -3            |
      | distributions,        |   | (replication factor 3)          |
      | ratings, pairs,       |   +---------+-----------------------+
      | recommendations       |             | ./load-dataset
      +---------+-------------+             | (ozone fs -put)
                |                           |
      +---------+---------------------------+-------------------------+
      | the repository (bind mounts)                                  |
      | ./dataset (goodreads CSVs) - ./extra (synthetic reviews)      |
      | ./graph (job + notebook + results) - ./data (ozone storage)   |
      +---------+-----------------------------------------------------+
                | reads the CSVs directly
      +---------+----------------------+
      | ionize-api-bash        :8001   |
      | live engine: cut/awk/sort/     +------> Exposed also to the webapp
      | uniq over the raw CSVs,        |
      | no Ozone, no Spark, no state   |
      +--------------------------------+
```

| component | role |
|---|---|
| `data-init` (one-shot) | prepares `./data` and `./graph` owned by uid 1000 before anything starts |
| `scm` :9876 | Ozone block manager (safe mode, pipelines) |
| `om` :9874 | Ozone namespace: volumes, buckets and keys |
| `recon` :9888 | Ozone monitoring UI |
| `datanode-1..3` | store the blocks; every key has 3 replicas, one per datanode |
| `spark-master` :7077/:8080 | Spark scheduler |
| `spark-worker-1..3` :8081-8083 | run the executors (2 cores, 512 MB each) |
| `spark-notebook` :8888 | interactive playground: driver in client mode, executors on the workers |
| `ionize-api` :8000 | static webapp + spark engine: serves the precomputed results |
| `ionize-api-bash` :8001 | bash engine: the same queries computed live with awk |
| `./load-dataset`, `./run-graph`, `./api-test`, `./api-test-bash` | host scripts: load, batch, smoke tests |

The flows, in order:

1. `./load-dataset` execs into `om` and puts the 4 CSVs (plus the
   synthetic extra file) into Ozone with replication 3.
2. `./run-graph` spark-submits the RDD job: the executors read
   `ofs://om/goodreads/dataset` and materialize the graph and all its
   answers to `ofs://om/goodreads/graph/`, which is fetched into
   `./graph/results/`.
3. Every query the webapp asks is then answered without the cluster:
   `ionize-api` serves the precomputed view, `ionize-api-bash` computes
   the same thing live from the CSV mounts — the engine selector makes
   the difference measurable.
4. The notebook drives the same cluster from its own client-mode driver,
   with the executors on the three workers.

Sized for a laptop: every container has a memory cap and tuned heaps
(see Design decisions); the batch/serving split and its trade-offs are
explained in *How the precomputed serving works* (Usage).


## Usage

### Start

    docker compose up -d --build    # plain up -d after the first build

14 services (the one-shot `data-init` exits 0 by design):

    docker compose ps

Watch: SCM http://localhost:9876, OM http://localhost:9874, Recon
http://localhost:9888, Spark master http://localhost:8080 (workers at
8081, 8082 and 8083), Jupyter http://localhost:8888, the spark engine
http://localhost:8000 and the bash engine http://localhost:8001.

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
synthetic reviews, generated by `extra/make-reviews-extra.py`) into the
sibling bucket `ofs://om/goodreads/dataset-extra`, so the dataset bucket
stays pristine.


### The author–reviewer graph (the assignment)

One command runs the whole pipeline:

    ./run-graph

It re-loads the dataset (idempotent), `spark-submit`s
`graph/author_reviewer_graph.py` on the 3-executor cluster and fetches the
small outputs into `graph/results/`. The job builds the bipartite author–reviewer graph from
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

The answers are served by the queries of the API section below (and
explored in the notebook). Extra `spark-submit` arguments are forwarded
to the job: `./run-graph --k 3` recommends for pairs sharing 3+ common
edges.

### Notebook

Visit http://localhost:8888 and execute the cells step by step.


### REST API + webapp

The queries of the assignment, served as a web application would use them.
`ionize-api` (bottle, `api/app.py`, port 8000) serves the static page and a
JSON API over the *precomputed* RDD results. `ionize-api-bash`
(`api/bash_api.py`, port 8001) answers the same queries computing them
live with bash tools.

Example with `curl`:

    curl -s -X POST localhost:8000/query \
        -H 'Content-Type: application/json' \
        -d '{"query": "reviews_of_author", "param": "17168715"}'
    # Answer: 
    # 200 {"query": "reviews_of_author",
    #      "result": {"reviews": 39, "distinct_reviewers": 1, ...},
    #      "timing": {"compute_ms": 0, "total_ms": 1}}

| endpoint | what |
|---|---|
| `GET /health` | plain text: graph size (spark) or live counts (bash) |
| `GET /authors`, `GET /users` | static pickers (ids + names from the dataset CSVs) |
| `POST /query` | answer a query directly: one of those below |
| `OPTIONS /query` | CORS preflight (bash engine; the page at :8000 calls :8001) |

The queries:

| query | param | what |
|---|---|---|
| `reviews_of_author` | `author_id` | Q2, parameterized: the review count (+ distinct reviewers) |
| `reviewers_of_author` | `author_id` | Q1 for one author: its reviewers with names |
| `ratings_of_author` | `author_id` | the 0–5★ histogram of its reviews next to the graph-wide one (the webapp chart: Dav Pilkey is 12×1★+12×5★, most authors are 5★ walls) |
| `authors_with_reviews_over` | `n` (default 2) | query-driven author picker: authors with more than n reviews, counts included — with n=2 all 112 qualify (min is 9); n=30 leaves just Alexandra Noir's 39 |
| `reviewers_distribution` | — | Q1: the reviewers-per-author histogram + stats |
| `users_with_common_edges` | `k` (default 2, ≥ per the assignment's "2*") | query-driven user picker: users appearing in qualifying pairs with their pair counts (k=2 → 4 users; k=3 → empty, honestly) |
| `recommendations_for_user` | `user_id` | Q3, parameterized: the qualifying pairs and what to recommend this user, with the display names of the other users and of the recommended authors |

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

Generated some new data samples to get better matches on the
results.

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

The API (`ionize-api`) serves the batch results the RDD job fetched into
`./graph/results`: the graph work stays batch and queries answer in about
1 ms. `ionize-api-bash` answers the same queries live from the raw CSVs
with awk (python as glue). See *How the precomputed serving works* (Usage).

The webapp (`web/index.html`, no frameworks, one file) fills the pickers
from queries (authors with more than N reviews, users sharing K common
edges, verified counts) and charts the 0 to 5 stars of each author. The
CSS is UIB corporate blue from the BSAI portal.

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

With this tiny amount of data a python script using bash tools like awk
is simpler and fast enough. When developing real systems it is worth
knowing the scale well, to pick the simplest tool that does the job.
Sometimes that is a script with tools from the 80's that does not eat
all your pricey RAM ;)


## AI usage

The used prompts can be found in PROMPT.md

### Models & tools

- MiMo-V2.6-Flash (opencode): Assignment translation
- GLM-5.3-Flash (opencode): docker compose for the Ozone + Spark clusters,
  the Spark image with the Ozone connector, load-dataset and README
  (interactions 2-5 of PROMPT.md).
- GLM-5.3-Flash (opencode): the RDD graph job, run-graph, the synthetic
  extra reviews, the notebook and the first results tables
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
