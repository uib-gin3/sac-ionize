# Ionize

If you physically ionize ozone, you can make it spark.


## Abstract

An Apache Ozone cluster stores the Goodreads dataset, and an Apache Spark
cluster reads it from Ozone and, using RDD primitives, computes the graph
to answer several queries.

I also developed a little API to expose the queries to a simple web application
and compare it with another API that parses the CSVs with bash commands
directly, avoiding the Spark + Ozone, because with this tiny amount of data
a Python script using bash tools like awk is simpler and fast enough.
I found it interesting to do the comparison. When developing real systems it is worth
knowing the scale well, to pick the simplest tool that does the job.
Sometimes that is a script with tools from the 80s that does not eat
all your pricey RAM ;)

Note that this practice has been highly vibe-coded. Details are in the
_AI usage_ section as well as in `PROMPT.md`, where there is a log of the
interactions. Yes, probably vibe coding the queries means that I won't be
able to write the queries myself, but soon no one will, anyways...
Being honest, grade as you wish :)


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


## Usage

Start docker:

    # takes about 60s assuming a good internet connection
    # downloads about 2 GB of data
    # will consume ~5 GB of RAM

    docker compose up -d --build 

One command runs the whole pipeline:

    ./run-graph

The answers are served by the queries of the API section below (and
explored in the notebook). Extra `spark-submit` arguments are forwarded
to the job: `./run-graph --k 3` recommends for pairs sharing 3+ common
edges.


### REST API + webapp

The queries of the assignment, served the way a web application would use them.
`ionize-api` (bottle, `api/app.py`, port 8000) serves the static page and a
JSON API over the *precomputed* RDD results. `ionize-api-bash`
(`api/bash_api.py`, port 8001) answers the same queries computing them
live with bash tools.

Visit with the browser:

    http://localhost:8000/

The queries can be issued with curl:

    curl -s -X POST localhost:8000/query \
        -H 'Content-Type: application/json' \
        -d '{"query": "reviews_of_author", "param": "17168715"}'
    # Answer:
    # 200 {"query": "reviews_of_author",
    #      "result": {"reviews": 39, "distinct_reviewers": 1, ...},
    #      "timing": {"compute_ms": 0, "total_ms": 1}}

### Notebook

Visit http://localhost:8888/notebooks/author_reviewer_graph.ipynb
and execute the cells step by step.


### Tests

There are also some tests for both the Spark and bash APIs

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



## Relevant design decisions

Official images, one Ozone role per container: scm (block management), om
(namespace) and recon (monitoring) form the control plane, and datanode-1..3
are the 3 Ozone nodes storing data with replication factor 3.

Configuration is environment-driven (`OZONE-SITE.XML_*`), the official
ozone-docker compose pattern, plus the runner's startup helpers (`ENSURE_*`,
`WAITFOR`) to order scm → om → recon deterministically.

Spark reaches Ozone through the `ozone-filesystem-hadoop3` jar (versions
matched to the cluster) and a `core-site.xml` baked into a small Dockerfile
on top of `apache/spark:4.3.0`, with `fs.defaultFS=ofs://om` so plain paths work.
The dataset is mounted read-only where it gets loaded from (om) and where
the RDD work happens (the spark containers).

The cluster data lives in `./data`, bind-mounted relative to the compose
file, so the repository is portable: clone it anywhere and the data follows
(and is visible with a plain `ls data/dn1`). A one-shot `data-init` service
leaves it owned by uid 1000 (the hadoop user of the Ozone containers) no
matter who clones it.

Some new data samples were generated with AI to get better matches on the
results.

Datanodes register by hostname instead of container IP
(`hdds.datanode.use.datanode.hostname=true`): Ratis persists the peer
addresses of its pipelines and Docker churns IPs on every boot, which
orphaned them (we hit exactly that).

The graph job (`graph/author_reviewer_graph.py`) is pure RDD primitives
(`map`/`filter`/`distinct`/`groupByKey`/`reduceByKey`/`join`/`flatMap`) and
parses the CSV with Python's `csv` reader inside `map` (the review text
column has quoted commas). `saveAsTextFile` refuses to write into existing
directories, so the job deletes `ofs://om/goodreads/graph/` first and is
re-runnable. Outputs are written with `coalesce(1)` (tiny data), so each
one is a single `part-00000`.

The `spark-notebook` service reuses the same Spark image base plus Jupyter
and matplotlib, in its own `Dockerfile.notebook` so the master/workers do
not carry them. It runs as root only because `./graph` is a bind mount
owned by whoever cloned the repo (the port is localhost-only and tokenless).

The API (`ionize-api`) serves the batch results the RDD job fetched into
`./graph/results`: the graph work stays batch and queries answer in about
1 ms. `ionize-api-bash` answers the same queries live from the raw CSVs
with awk (Python as glue).

The webapp (`web/index.html`, no frameworks, one file) loads the author
lists from /authors and answers on button click: Q1 the reviewers of an
author plus the whole graph reviewers per author histogram, Q2 the review
count of an author with its ratings chart from 0 to 5 stars, and the
query driven recommendations picker with verified counts. The CSS is UIB
corporate blue from the BSAI portal.

Sized for a 16 GB laptop: `OZONE_HEAPSIZE` 1 GB per Ozone role, 512 MB
Spark daemons, 512 MB driver/executors, and `mem_limit` = `memswap_limit`
per container, so a hungry container is OOM-killed instead of filling swap.
Absolute ceiling ~13.5 GB.


## Setup

Tested on Debian 13 with Docker 29.x and the compose plugin. The stack is
sized for a laptop: it idles around 3 GB of RAM and peaks around 5 GB
while a small job runs, and every container has a hard memory cap so it can
never eat the host. Disk-wise, the cluster data lives inside the repository
(`./data`), so leave a few GB free where you clone it: Ozone refuses to
write on filesystems with less than ~2% free and wants room for its
containers.

    git clone https://github.com/uib-gin3/sac-ionize
    cd sac-ionize

The first start pulls `apache/ozone` and `apache/spark` (~2 GB of images)
and builds the Spark image on top, adding the Ozone connector, plus a
Jupyter variant for the notebook service and the APIs for the web application.


## Architecture

One Ozone cluster stores the data, one Spark cluster computes the graph
as a batch, and two stateless APIs serve it.

```
                +------------------------------------+
                |           user browser             |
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

| component                                                        | role                                                                           |
|------------------------------------------------------------------|--------------------------------------------------------------------------------|
| `data-init` (one-shot)                                           | prepares `./data` and `./graph` owned by uid 1000 before anything starts       |
| `scm` :9876                                                      | Ozone block manager (safe mode, pipelines)                                     |
| `om` :9874                                                       | Ozone namespace: volumes, buckets and keys                                     |
| `recon` :9888                                                    | Ozone monitoring UI                                                            |
| `datanode-1..3`                                                  | store the blocks (every key has 3 replicas, one per datanode)                  |
| `spark-master` :7077/:8080                                       | Spark scheduler                                                                |
| `spark-worker-1..3` :8081-8083                                   | run the executors (2 cores, 512 MB each)                                       |
| `spark-notebook` :8888                                           | interactive playground: driver in client mode, executors on the workers        |
| `ionize-api` :8000                                               | static webapp + spark engine: serves the precomputed results                   |
| `ionize-api-bash` :8001                                          | bash engine: the same queries computed live with awk                           |
| `./load-dataset`, `./run-graph`, `./api-test`, `./api-test-bash` | host scripts: load, batch, smoke tests                                         |

The flows, in order:

1. `./load-dataset` execs into `om` and puts the 4 CSVs (plus the
   synthetic extra file) into Ozone with replication 3.
2. `./run-graph` spark-submits the RDD job: the executors read
   `ofs://om/goodreads/dataset` and materialize the graph and all its
   answers to `ofs://om/goodreads/graph/`, which is fetched into
   `./graph/results/`.
3. Every query the webapp asks is then answered without the cluster:
   `ionize-api` serves the precomputed view, `ionize-api-bash` computes
   the same thing live from the CSV mounts (the engine selector makes
   the difference measurable).
4. The notebook drives the same cluster from its own client-mode driver,
   with the executors on the three workers.

Sized for a laptop: every container has a memory cap and tuned heaps.


## AI usage

The prompts used can be found in `PROMPT.md`.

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
