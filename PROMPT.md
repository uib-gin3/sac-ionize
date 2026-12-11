# sac-ionize prompt log

This file keeps the prompt of the assignment plus the interactions that
shaped the implementation. The idea: with this file, an empty repository
and an AI coding agent, more or less the same implementation comes out.

## Interaction 1 - Translate assignment

> "Translate to english SAC_slides/slides/unit10/tema-10-mapreduce.html#/entregable and store it as /tmp/aa.md"

## Interaction 2 - Create docker & docker compose for ozone + spark

This is the 4rt assignment from the university covering the subject 21794 - Sistemes Actuals de Computació at the University of the Balearic Islands.

You can find the syllabus at https://academic.uib.es/doa/consultaPublica/look%5bconpub%5dMostrarPubGuiaDocAs?entradaPublica=true&idiomaPais=es.ES&_anoAcademico=2026&_codAsignatura=21794

I've already done three other assignments that you'll find at:
- /home/bartomeu/src/gin3-2026-27/sac-sock-calc
- /home/bartomeu/src/gin3-2026-27/sac-restad
- /home/bartomeu/src/gin3-2026-27/sac-strike

I want you to follow that style.

On this assignment is important to keep the PROMPT.md with the log of all prompts. You can take the sac-strike/PROMPT.md as example.

Create a docker-compose with 3 Apache Ozone nodes and 3 Apache Spark nodes mounting the dataset directory in order to load it.

Document on the readme how to start them.

Decisions:

- One `docker-compose.yml` for everything: Ozone control plane (scm, om,
  recon) plus datanode1-3 as the 3 Ozone nodes (replication factor 3), and
  Spark master + worker1-3. Official images, one role per container:
  `apache/ozone:2.2.2`, `apache/spark:4.3.0`.
- Configuration as environment variables (`OZONE-SITE.XML_*`), the official
  ozone-docker compose pattern, plus the runner's startup helpers
  (`ENSURE_SCM_INITIALIZED`, `ENSURE_OM_INITIALIZED`, `WAITFOR`) ordering
  scm → om → recon.
- Spark reaches Ozone through a small Dockerfile on top of `apache/spark`:
  the `ozone-filesystem-hadoop3` jar (versions matched) from Maven Central
  plus `core-site.xml` (`fs.ofs.impl`, `fs.defaultFS=ofs://om`) and
  `spark-defaults.conf` (512 MB driver/executors). Built once by compose
  for the master and the three workers.
- The dataset is mounted read-only into om (the loader) and the spark
  containers; `./load-dataset` execs into om and loads the 4 CSVs as
  `ofs://om/goodreads/dataset`, idempotently (ozone fs -mkdir -p + -put -f),
  taking volume/bucket as parameters so the later demo automation can reuse
  it.
- Host ports: the four web UIs (9876 scm, 9874 om, 9888 recon, 8080 spark
  master), spark rpc 7077 and the worker UIs at 8081-8083.
- Two bugs found while verifying, both documented in the README:
  - the ozone jar ADDed into the Spark image lands root-owned mode 600, the
    JVM silently skips unreadable jars on a wildcard classpath, and
    `RootedOzoneFileSystem` goes missing until `chmod 0644`;
  - the first boot needs the first RATIS/THREE pipeline before SCM leaves
    safe mode; the 2-minute default `ozone.scm.pipeline.creation.interval`
    was shortened to 15 s.

## Interaction 3 - RAM requirements

> "How much RAM is needed to use it? Document it also it at the readme."

Decisions:

- Measured, not estimated: the numbers in the README come from
  `docker stats` on the real run (idle vs while the smoke job runs), not
  from arithmetic.
- Heaps tuned down from the production defaults for a 16 GB laptop:
  `OZONE_HEAPSIZE` 1024 MB per Ozone role (512 MB for recon),
  `SPARK_DAEMON_MEMORY`/driver/executors 512 MB. Real usage: ~3 GB idle,
  ~4.5 GB peak with the 3 executors up — the JVMs idle far below their
  `-Xmx`.

## Interaction 4 - container limits

> "Can you set limits to the containers to avoid consuming too much?"

Decisions:

- Every container gets `mem_limit` = `memswap_limit` (no swap bleed):
  1536 MB for scm, om, datanodes and workers; 768 MB for recon and the
  spark master. The caps sit a bit above the tuned heaps, so a runaway
  container is OOM-killed (visible) instead of eating the laptop.
- Executors run inside the worker containers, so the Spark defaults live in
  `spark-defaults.conf` (512 MB) keeping the workers inside their cap;
  `SPARK_WORKER_CORES=2`, `SPARK_WORKER_MEMORY=1g`.
- CPU untouched: idle JVMs barely use it and the workers only offer 2 cores
  each. Absolute ceiling ~13.5 GB, real usage ~3-4.5 GB.

## Interaction 5 - data on another path, relative and portable

> "Can docker use space from another path other than the default one, like setting en envar or some docker-compose setting? ... I just want to know how to do it. I would like to use the space of the current directory anything that needs to be downloaded to be stored here. I would like the path to be relative so is portable"

Decisions:

- The cluster data moved from named volumes to relative bind mounts under
  `./data` (one subdir per role, like separate disks per node), resolved
  against the compose file: the repository is portable and the data is
  visible with plain `ls`. Reset is `docker compose down && rm -rf data`.
- Root-owned bind dirs break Ozone (uid 1000 cannot chmod), so a one-shot
  `data-init` service mkdirs the subdirs and chowns them to uid 1000 (the
  containers' hadoop user) before anything starts: works for whoever
  clones, on any machine. The custom ozone image built for the volume
  ownership trick became unnecessary and was dropped.
- Moving *images* (the "downloaded" part) needs Docker's `data-root` in
  `/etc/docker/daemon.json`: machine-wide config, absolute path only, no
  envvar — out of the repository's scope; documented for the host, not
  shipped.
- Two restart-with-persisted-data bugs hit on the way and fixed:
  - ratis persists pipeline peer addresses as container IPs, and docker
    churns IPs per boot, leaving the pipelines orphaned (`NOT_IN_CONF`,
    leader election livelock); datanodes now register by hostname
    (`hdds.datanode.use.datanode.hostname=true`), stable across boots;
  - Ozone also refuses nodes with little free space (5 GB data + 1 GB
    metadata per datanode): with the data on the small root disk the
    pipelines never formed. The bind mounts now live where the space is.
- Verified end to end: `down` → `up` keeps the dataset, pipelines reopen in
  ~45 s, `./load-dataset` overwrites cleanly, and the pyspark smoke test
  counts 6608 lines across the 4 CSVs (1652 in reviews.csv) through
  `ofs://om` from the 3-executor cluster.

## Interaction 6 - complete the assignment: the RDD graph

This is an assigment from the univesity. you can find the assignment at the
assignment section of the README. Also the prompts and interactions that
has been used so far at PROMPT.md where the meaningful interations has to
be logged. I would like the assingment to be completed with the queries
asked:

> - Using `RDD` primitives, generate (and save) the resulting graph between authors and
>   reviewers. Regarding the graph structure:
>   - What is the distribution of reviewers per author?
>   - How many reviews does an author have?
>   - What recommendation would you give to a user who has 2* common edges with another?
> - Deliverable: Repository + report (notebook, doc, PDF, etc.)

Follow-up answers that shaped the implementation:

- Report format: "The report must be sections in the README.md there is no
  need for a new file. Also create the jupyter notebook. I want an script
  to do all of it (documented in the readme) and also a simple notebook to
  play interactively."
- Question 3 (analysis showed no user pair shares 2+ common edges on the
  raw data — max is 1): "Can you alter the data adding some additional file
  that will make the situation happen".
- Git: leave the working tree uncommitted.

Decisions:

- The graph is the bipartite author–reviewer graph: an edge `(author,
  user)` per review. First numbers computed offline (a local python script
  over the CSVs) as ground truth to verify the Spark job against: 1651
  reviews, 112 authors, 107 users, 114 distinct edges; 110 authors with 1
  reviewer and 2 with 2; reviews/author 9–39 mean 14.74; max common edges
  between two users = 1.
- `graph/author_reviewer_graph.py`, pure RDD primitives
  (`map`/`filter`/`distinct`/`groupByKey`/`reduceByKey`/`join`/`flatMap`):
  CSV parsing with Python's `csv` reader inside `map` (quoted commas),
  edges saved as an edge list with weights plus an author → reviewers
  adjacency list under `ofs://om/goodreads/graph/` (replication 3,
  `coalesce(1)` per output, previous output deleted at start so it is
  re-runnable). Question 3 runs per author: 2-combinations of its
  reviewers → `((userA, userB), author)` pairs → groupByKey → count →
  filter ≥ k → join both users' neighbourhoods → recommend the symmetric
  difference. Threshold `--k`, default 2 as the assignment says.
- `./run-graph` does all of it: `./load-dataset` (idempotent) +
  spark-submit on the cluster + fetching the small outputs into
  `graph/results/` with `ozone fs -cat`. Documented in the README.
- Question 3 on the raw data: honest finding first (no pair reaches 2
  common edges; the 2 pairs with 1 common edge have identical
  neighbourhoods, so nothing to recommend), then the alteration the user
  asked for: `extra/make-reviews-extra.py` generates
  `extra/reviews-extra.csv` — 6 deterministic synthetic reviews between
  existing users and existing authors (real book_ids from book.csv, review
  ids 9000000000+) creating 4 user pairs with exactly 2 common edges and
  non-empty recommendations. It loads into the separate bucket
  `ofs://om/goodreads/dataset-extra` (load-dataset mounts `./extra` into
  om), the raw dataset bucket stays pristine, and the job saves both the
  pure and the augmented graph.
- Report = README sections (Results: the graph, Q1, Q2, Q3 with tables) +
  `graph/author_reviewer_graph.ipynb`: the same computation cell by cell
  (SparkSession on `spark://spark-master:7077`, executed headlessly with
  `jupyter nbconvert --execute` so it ships with outputs and figures).
- New `spark-notebook` service: the same Spark image base plus jupyter and
  matplotlib in a separate `Dockerfile.notebook` (master/workers do not
  carry them); runs as root to write the `./graph` bind mount, tokenless,
  port bound to 127.0.0.1. PYTHONPATH points at the image's pyspark/py4j
  zips since the jupyter kernel is a plain python3 process; HOME=/tmp
  because the spark user's home is /nonexistent.
- Bugs hit and fixed along the way: the job read the extra file from the
  wrong bucket name (load-dataset's `dataset-extra` vs the job's `extra`);
  `distribution_summary` iterating an RDD instead of collecting it; a
  f-string precedence bug printing the Q1 histogram; partial outputs of a
  failed run blocking `saveAsTextFile` (now cleaned at job start); and in
  the notebook, grouping the weighted `(author, user)` RDD instead of the
  distinct pairs (Q1 and Q3 were silently wrong until fixed).
- All results verified: job outputs and executed notebook match the
  offline ground truth exactly (114/120 edges, Q1 {1: 110, 2: 2}, Q2
  histogram, 2 raw common-edge pairs, 4 augmented qualifying pairs with
  the expected recommendations).

## Interaction 7 - REST API + webapp over the queries

> Now I would like to expose those queries as a simple REST API. You can
> find examples of how I like rest APIs at ~/src/student/sac/sac-strike
>
> The idea is to create a simple static webpage that calls the API and get
> the result simulating interating those queries with a real web
> application.
>
> The idea is that the webapp can set parameters on each query like setting
> the author from a list to get How many reviews does an author, or
> selecting a user and get recommendations.
>
> Or select an author and plot the distribution of the rewers.
>
> In real data this call would be live or queue and answered with polling
> to avoid the users to overload the system?

Follow-up answers that shaped the implementation:

- Service name: "Instead of restapi ionize-api".
- Job queue design (asked "How whould you implement the jobs? Will you
  queue them somewhere and consume?"): chose "Redis-backed jobs" over the
  in-process stdlib queue.
- "Add timing to all the queries so the user sees not just the result also
  how much time they taken."
- Distribution plot = the global Q1 histogram; one service serving static
  page + API; async (202 + poll) for every query (the three recommended
  options confirmed).

Decisions:

- API style follows sac-restad (the base of sac-strike): bottle in a
  single file (`api/app.py`), resource routes, plain-text `/health`,
  docstrings with the curl, `X-Response-Time` header via before/after
  hooks, meaningful status codes (202 + Location, 404 unknown entity/job,
  422 bad body/query, 503 + Retry-After when the queue is full),
  python:3.12-slim + uv + bottle + gunicorn (1 worker, 8 threads) —
  `Dockerfile.api`.
- Data: the API serves the precomputed batch results
  (`./graph/results/*.txt` mounted read-only) plus author/user names from
  the dataset CSVs: the expensive graph work stays batch, the API serves
  what the batch produced. This is the answer to the live/queue question:
  real graph queries are jobs — the API enqueues (bounded Redis list,
  `BRPOP`ed by 2 worker threads in the API container) and answers
  `202 + Location: /query/<id>`; clients poll `GET /query/<id>` until
  done; a full queue answers `503 + Retry-After` instead of accepting work
  it cannot serve. The worker "latency" (`QUERY_LATENCY_MS`, 1500)
  simulates the Spark round-trip; on real data the worker would submit to
  the batch engine — Spark's own scheduler is the queue — and poll it.
- Every job is timed: created_at/started_at/finished_at in the job hash;
  the poll returns `queued_ms` (admission + queue wait), `compute_ms`
  (worker, includes the simulated latency) and `total_ms`; the webapp
  shows both the server breakdown and its own click → result wall time.
- Queries: `reviews_of_author` (Q2 parameterized), `reviewers_of_author`
  (Q1 per author), `reviewers_distribution` (Q1 histogram + stats),
  `recommendations_for_user` (Q3 parameterized, from recommendations.txt);
  `/authors` and `/users` pickers stay synchronous.
- `web/index.html`: single file, vanilla JS (no frameworks, no CDN):
  author → review count; author → global Q1 distribution bar chart on
  canvas + that author's reviewers (two parallel jobs); user →
  recommendation pairs; live queued/running/elapsed states and the timing
  lines. Served by the same bottle app at `/`; port 127.0.0.1:8000.
- `./api-test` (strike style): health, the four queries with poll + value
  assertions, 404/422 codes, a 30-post burst proving backpressure (12 of
  30 answered 503 + Retry-After: 2), and job state surviving
  `docker compose restart ionize-api` (jobs live in Redis, so the queue
  is shared state several API replicas could consume).
- Compose: `redis` (redis:8-alpine, 128 MB cap) and `ionize-api` services;
  data-init now also prepares `./graph` (mkdir results + chown 1000) so a
  fresh clone does not get a root-owned results dir from the bind mount.

## Interaction 8 - notebook: Q1.1 and cell timing

> TO the notebook add Q1.1 to see all the authors that has 2 or more
> reviews. Saying that this q1.1 is to satisty the curiosity of knowing
> with authors. Also add timing to the notebook calls.

Follow-up answer (to the "2 or more reviews or reviewers?" question):
"the Q1 plots a chart of authors on the Y and distinct reviewers of an
author on the X. There are many authors with 1 distinct review and few
with 2. I want to see who are those two as a Q1.1 query on the notebook."
Timing: "%%time per cell".

Decisions:

- Q1.1 = the `2` bar of the Q1 histogram, with names: filter
  `pure_edges.groupByKey()` to authors with ≥ 2 distinct reviewers and
  join `author.csv` (`distinct()` — the file repeats one row per book
  record). Expected and obtained: `33280 · Dav Pilkey` (5766440, 6871301)
  and `13531492 · L.J. Shen` (40887045, 61120478). Notebook-only
  curiosity: the batch job outputs and the API stay unchanged.
- `%%time` cell magic on every computation cell (Spark connect, edges,
  Q1, Q1.1, Q2, Q3 pairs, recommendations); the executed notebook ships
  with the wall times in its outputs (re-run with `jupyter nbconvert
  --execute --inplace`).

## Interaction 9 - dynamic charts and query-driven pickers

> The chart of the webapp Reviewers distribution is always the same just.
> There is any other chart that can be drawn realted to the author that is
> differnt from each one?. Also make a query before like show the authros
> with more than two reviews so the user can select then on the list the
> author and that is true. Do a similar thing before recomendations for a
> user do a query before sayint list users that have more than 2 common
> edges so then the user can find them on the list an do the recoomend.

Follow-up answers (to the chart choice and the pre-query metric):
"Ratings distribution" (per-author 0-5-star histogram vs the graph-wide
reference, needs new RDD outputs) and "Reviews over N" (literal reading,
adjustable threshold).

Decisions:

- Ground truth first: per-author rating histograms genuinely differ
  (author 33280 is bimodal 12x1-star + 12x5-star, author 17168715 is
  39x5-star); all reviews are 2020 (a timeline would be one bar);
  "reviews > 2" qualifies all 112 authors (min 9) and ">= 2 reviewers"
  gives exactly the 2 authors of Q1.1.
- The RDD job gained two pure-dataset outputs (the synthetic extra
  reviews must not pollute the ratings): `ratings_per_author/`
  (author,rating,count) and `ratings_distribution/` (rating,count
  graph-wide); run-graph fetches them; verified against the offline
  computation (sum 1651).
- Three new API queries: `ratings_of_author` (the author's 0-5 histogram
  plus the graph-wide reference and its reviewer list — one job feeds the
  chart), `authors_with_reviews_over` (param n, default 2, strict >),
  `users_with_common_edges` (param k, default 2, >= semantics matching
  the assignment's "2*"; k=3 honestly answers an empty list). Param
  validation now normalizes at enqueue (entities 404 when unknown,
  thresholds 422 when not integers) and the job stores the normalized
  value — the worker computes with an int, not the raw string.
- The webapp pickers are query results now: a threshold input + "Find
  authors"/"Find users" button runs the picker query as a job and the
  result populates the select with counts visible ("Dav Pilkey — 24
  reviews", "user — 3 pairs, up to 2 common edges"), so every option is a
  verified answer; both pickers auto-run once on page load. Empty lists
  disable the action buttons and explain themselves.
- The static Q1 chart left the webapp: widget 2 draws the per-author
  ratings histogram next to the graph-wide reference (bars scaled as
  shares of each series' total, raw counts labeled) — different for every
  author.
- Bugs caught by api-test: the burst harness initially expected the queue
  to be already full (it rewrites the flow: count accepted/refused over 30
  rapid posts), and the job hash stored the raw param string, so
  `reviews > "30"` died with int-vs-str (the normalization fix).

## Interaction 10 - UIB corporate styling

> On the webpage use a similar CSS to https://portal.bsai.uib.cat/ that
> are the corporate colors of the University www.uib.cat

Decisions:

- The tokens come straight from the BSAI portal stylesheet (attributed in
  a comment): institutional blue Pantone 300C #0065bd (dark #004e93),
  light fills #e7edf7 / border #c0d3fd / hover #d8e3f5, "UIB sans"
  (Arial fallback), plus the portal's dark-theme neutral swaps and its
  lighten-blue variant.
- The chrome mirrors the portal: skip-link, info banner (the /health line
  lives there), white header with the 3px blue rule, light nav strip with
  the job-pattern note, h1 in blue with 3px underline, the three widgets
  as cards (4px blue top border, surface fill), blue bold buttons,
  themed inputs/selects with blue focus outlines, site footer crediting
  the university, and the dark/light toggle (prefers-color-scheme +
  localStorage, aria-pressed) — no logo image hotlinked, text-only brand.
- The canvas charts read the CSS variables (getComputedStyle) so the
  author bars draw in institutional blue and the graph reference in the
  light border blue, redrawing on theme change — corporate in both
  themes. Still a single file, no frameworks, no CDN, no external fonts.

## Interaction 11 - white only, drop the dark theme

> on the webapp simplify the UI make it just white without the dark theme.

Decisions:

- The `[data-theme="dark"]` token block, the toggle button, its CSS and
  all the toggle JS (localStorage, prefers-color-scheme, chart redraw on
  toggle) are gone; `color-scheme: light` stays so UA form widgets stay
  light.
- Surfaces go plain white (cards, inputs, banner, nav strip, footer) —
  the blue corporate accents stay: 3px header rule, 4px card top borders,
  blue headings and buttons, and the chart keeps author bars in
  `--uib-blue` with the graph reference in `--uib-border`. The README
  wording was updated (light only, no dark mode, no toggle).

## Interaction 12 - nothing executes on page load

> When I load the page "the How many reviews does an author have? " si
> executed. I want just to execute it it the user clics the button.

Decisions:

- The auto-run block (`findAuthors(); findUsers();` — interaction 9's
  "pickers auto-run once on page load", superseded) is gone: page load
  performs zero query jobs, only the /health text fetch.
- The picker status lines start with a static muted hint ("the options
  below are the answer to the query above — run it to fill the list");
  selects empty, action buttons disabled until their Find button runs.
  Every query now waits strictly for its button click.

## Interaction 13 - buttons usable more than once

> I just can click the buttons once. I want to be able to change the
> values or lists and do the query again

Decisions:

- Root cause: `ask()` locked both buttons of the card for every click,
  but the done path never re-enabled them — only the two find callbacks
  managed button state, so one click froze the card forever.
- Fix: in the done path the locked buttons are re-armed BEFORE the render
  callback runs, because the result callbacks (review count, ratings,
  recommendations) leave buttons usable, while the find callbacks
  re-disable the action buttons themselves when their list came back
  empty — same visible behavior, now repeatable: change N/K or the
  selection and query again.
- Also reset the polling stage label at the start of each job, so a
  second run does not show a stale "running…" while still queued.

## Interaction 14 - widget 1 relabeled around reviewers

> in the first question Instead of Ask the graph, name it count reviewers
> and also highlight with bold the number of distinct reviewers instead of
> the number of reviews.

Decisions:

- The widget 1 action button now reads "Count reviewers" and the result
  leads with the big bold distinct-reviewers count ("2 distinct
  reviewers for Dav Pilkey (24 reviews)") — the reviews count moved into
  parentheses. No API change: `reviews_of_author` already returns both
  numbers. The section heading keeps the assignment's Q2 wording.

## Interaction 15 - names in the recommendations

> When recoomending authors it says recommend author 19790984. Add also
> the name of the auhor not just the id

Follow-up answer: names for both sides (the other user of the pair too).

Decisions:

- The recommendations stay ID-only on disk (recommendations.txt); the API
  decorates them: `q_recommendations_for_user` now returns `other_user`
  and each `recommended_authors` entry as `{id, name}` from
  `GRAPH.user_names`/`GRAPH.author_names` (loaded from the dataset CSVs).
  The webapp renders "with Georgette (5766440) (2 common edges) →
  recommend author Dav Pilkey (33280)" with `name || id` fallbacks.
- api-test gained two name assertions; the first one I wrote expected the
  requesting user's name where the *other* user's name shows up
  (pair[0] pairs Greg Hernandez with Georgette) — fixed the expectation,
  the API was right.

## Interaction 16 - the header pun

> The title is Ionize the author–reviewer graph · Spark + Ozone. Keep
> Ionize but the "subtitle" must be "ozone so you can make it spark." That
> way it reads: "Izone ozone so you can make it spark"

Decisions:

- The header subtitle became "ozone so you can make it spark." (the
  repo's opening line, pun kept); "Ionize" stays as the brand name and
  the browser-tab title is unchanged.

## Interaction 17 - fewer chrome: no health banner, no footer

> Remove the top line: "healthy, graph: 114 edges over 112 authors and
> 107 users, redis: ok, queue: 0/16, workers: 2, latency: 1.5s/query"
> Remove alos the footer "Styled after the BSAI portal — corporate
> identity of the University of the Balearic Islands. Data: goodreads
> sample, graph built with RDD primitives on Apache Spark + Ozone. "

Decisions:

- The webapp loses its chrome pieces: the `/health` banner (and its 5 s
  poll — page load now performs zero requests) and the footer block.
  The `/health` endpoint itself stays, `api-test` still exercises it.
- Header, nav note, skip-link, cards and the white-only corporate
  styling are unchanged.

## Interaction 18 - a bash engine, and the queue goes away

> The data is really few and I suspect that spack is a little bloated.
> I would like to have another API that gets the same results but
> processes the CSVs using bash commands like awk, sed, cut etc.
> I want the API to be a python that runs those bash commands (and some
> python glue if needed) and answers the same questins.
> Then modify the web so the user can ask spark or the bash-python so it
> can feel the difference with the timiing. Do you think it makes sense
> or is too complicated?
>
> Why there is a simulated round trip?

Follow-up answers:

- On "makes sense or too complicated": it makes sense — the right lesson
  is that a cluster is for batch, not for per-click queries on tiny data;
  scoped as a small sync API it is not complicated. The complexity to
  avoid: no queue for the bash engine (it can answer synchronously) and
  no fake "fairness" via real spark-submit per query.
- On the simulated round trip (explained: the job pattern needs
  observable latency, the cluster stays protected, the batch engine would
  be the real queue): the user chose "near-zero latency" — and then,
  "If when run-graph the queries are fast remove the queue and run the
  api call direcly that way is simpler and also we can compre with the
  bas."

Decisions:

- The spark API (ionize-api) lost all the job machinery: Redis, the
  BRPOP workers, `202 + Location`, `GET/DELETE /query/<id>`, the bounded
  queue with its `503 + Retry-After`, the job hashes and the
  `QUERY_LATENCY_MS` knob. `POST /query` now validates, computes and
  answers `200 {"query", "result", "timing": {"compute_ms", "total_ms"}}`
  — stateless and direct. The redis service left the compose file (and
  its orphan container was removed); the async pattern stays in the
  history (interaction 7) and is documented as the pattern that returns
  for genuinely expensive live queries.
- `api/bash_api.py`: the same seven queries, the same result shapes, no
  queue — synchronous by design. The aggregations are bash: `cut`/`awk`/
  `sort`/`uniq` pipelines over the raw CSVs; gawk with `FPAT`
  (quote-aware CSV splitting) for anything after the review-text column;
  the recommendation machinery (distinct edges → pairs of each author's
  users → `sort | uniq -c` → ≥k → symmetric difference of the two
  users' author sets) in awk; python only as glue (subprocess, names
  from author.csv/user.csv, JSON, threshold normalization).
  New `ionize-api-bash` service on 127.0.0.1:8001 (same image, gawk
  added to Dockerfile.api): only the dataset and extra CSV mounts, no
  Ozone, no Spark.
- The pair machinery runs on the augmented data (raw + the synthetic
  reviews-extra.csv), exactly like the spark API; Q1, Q2 and the ratings
  stay pure — mirroring where each output came from.
- Webapp: an engine selector in the nav strip (spark · precomputed batch
  vs bash · live awk); one unified sync `ask()` for both engines, the
  bash base URL derived from `location.hostname` (works for localhost
  and 127.0.0.1); the nav note now says both engines answer directly and
  the timing line labels the engine.
- `api-test` rewritten for the sync flow (no polls, no burst, no restart
  section); new `api-test-bash` with identical assertions plus CORS
  checks (`Access-Control-Allow-Origin` on responses, OPTIONS preflight
  200). Both "all good": spark ~0 ms, bash ~5-85 ms of real awk.
- Bugs caught by the bash test: the pair pipeline first read only the raw
  CSV (max common edges = 1 — the qualifying pairs live in the augmented
  data), and the FPAT regex was passed with literal backslashes (worked
  anyway, gawk treats `\"` as `"`), while the real killer was FPAT
  applying to *every* input file: the space-separated pairs file came
  through as one field per line, so the recommendation program compared
  garbage — fixed by splitting the pair lines by hand inside the awk.

## Interaction 19 - explain the precomputed serving in the README

> Explain how this pre-comptumed works. Can I make any query of the
> cumputed graph and it will be fast, whould that be OK for a production
> system? The only constly operation would be to update the graph with
> new data?
>
> yes add th a how the precomputed serviw works, also compare with witht
> eh bash saying that bash is always live but may not scale.

Decisions:

- New README section *How the precomputed serving works* (Usage, right
  after the REST API section): the two-step flow (batch materializes the
  anticipated questions → the API serves a dict lookup), what is fast
  and what needs a new batch, the production verdict (materialized
  views / serving layer: freshness management, hot-swap refresh instead
  of the restart, a proper serving store at scale, versioned outputs),
  the answer to "is updating the graph the only costly operation" (the
  batch recompute + serving refresh + the staleness window), and the
  bash comparison as asked: always live, always fresh, but it may not
  scale — per-request O(dataset) vs O(1), with a comparison table.
- Design decisions got a one-line pointer to the section; no code
  changes — the answers were already implemented in the previous rounds
  (hot-swap refresh stays a documented future work, today a container
  restart picks up new batch results).

## Interaction 20 - architecture section with ASCII art

> At the README.md add a section called architecture with an ASCII art
> and a brief explanation of the architecture and all the containers and
> components.

Decisions:

- New top-level README section *Architecture* (after Setup, before
  Usage): one ASCII diagram of both paths — the browser into
  ionize-api (:8000, webapp + precomputed spark engine) and
  spark-notebook (:8888, client-mode driver) feeding the Spark cluster
  (master + 3 workers) whose RDD job runs over ofs:// into the Ozone
  cluster (scm/om/recon + 3 datanodes, rf 3); the fetched
  ./graph/results close the loop back to ionize-api, the repository
  bind mounts (./dataset ./extra ./graph ./data) feed load-dataset and
  the live awk engine ionize-api-bash (:8001).
- A components table (all 14 containers + the host scripts) and four
  numbered flows (load → batch → queries → notebook), closing with the
  laptop-sizing note and a pointer to *How the precomputed serving
  works*. No code changes.

## Interaction 21 - ASCII-only diagram

> Use --- and + to make the squares

Decisions:

- The Architecture diagram was redrawn with plain ASCII: `+` corners and
  tees, `-` horizontals, `|` verticals, `v`/`^` arrowheads — no
  box-drawing Unicode. During the redraw one column mismatch surfaced
  and was fixed (the notebook box connectors were one column off from
  the browser tee and the spark:// run); all lines ≤74 columns.

## Interaction 22 - simplify two paragraphs, fix the README prose

> Simplify those two paragraphs on the README so they are about 3 or 4
> lines each. [...] Do not use dashes nor ; . Try to do not seem that
> much of an LLM. Check all the README to fix grammar and spelling

Follow-up answer: the no-dash and no-semicolon rule applies to the two
rewritten paragraphs only; the rest of the README keeps its punctuation
and gets grammar and spelling fixes.

Decisions:

- The two Design paragraphs now fit in 4 lines each: the API one (batch
  results served in about 1 ms, the bash engine answering the same
  queries live with awk, python as glue) and the webapp one (query
  driven pickers with verified counts, the per author ratings chart,
  UIB corporate blue from the BSAI portal). The dropped details live in
  PROMPT.md (interactions 7 and 18) and in *How the precomputed serving
  works*.
- The grammar pass also covered the user's own recent edits, keeping
  their voice: abstract ("parses", API caps, full sentence), setup
  final period, the run-graph line wrap, the notebook sentence ("to be
  able the execute" fixed), "Generated some new data samples", the
  Observations awk paragraph (amount, a script, pricey, knowing the
  scale well, keeping the ;) and the bash box arrow exiting through the
  border column.
- The Results section had been removed by the user in the meantime: the
  two dangling references now point at what exists (the generator
  script for the why of the synthetic reviews, and the API queries plus
  the notebook for the answers), and the stale "The queries, all jobs:"
  became "The queries:".

## Interaction 23 - the Q1 chart and the Q1/Q2 inversion

> I would like some kind of chart that answers: "What is the distribution
> of reviewers per author?" to put in the webapp. What would you suggest?

Follow-up: remove the filter, rename the button to "Find reviewers", make
the first question "How many reviewers (not reviews) does an author have",
make the second one "Count reviews", because inverting the cards aligns
them better with the assignment.

Decisions:

- The first card is now Q1. The threshold picker (authors with more than
  N reviews) is gone, the button reads "Find reviewers", and one click
  answers reviewers_of_author for the selection and draws the whole graph
  reviewers per author histogram (reviewers_distribution) on a second
  canvas, each answer with its own timing line.
- The ratings card became Q2 ("Count reviews"): the big number is the
  review count, the reviewer list moved to the Q1 card, the ratings chart
  is untouched.
- A clipped histogram (distribution bars starting at the picker threshold)
  was discussed and dropped together with the filter: no author reaches
  3 distinct reviewers, so the clip only produced empty charts.
- Both author dropdowns load on page load from /authors, a name list of
  the ionize-api origin (the bash engine has no /authors route), so the
  "nothing runs on load" rule now covers the assignment queries only.
- authors_with_reviews_over stays in both APIs and both test scripts: a
  correct query that the webapp no longer calls. Only web/index.html
  changed, plus this README paragraph and this log entry.

## Interaction 24 - suggested authors in the Q1 and Q2 cards

> Suggest under question 1 and question 2 who to select to make the
> response interesting. On the first question suggest one author with 1
> reviewer and another one with two reviewers. On the second chart suggest
> one author with all the reviews at the same stars and another one that
> has reviews with different amounts of stars.

Decisions:

- Reading "1 / 2 reviews" as the bars of the Q1 histogram, that is,
  distinct reviewers: no author has fewer than 9 reviews. The Q1 pair is
  Dav Pilkey and L.J. Shen (the only authors with 2 distinct reviewers)
  plus J.K. Rowling (9 reviews, 1 reviewer) for the other extreme.
- Q2 suggests Amy Poehler (20 reviews, every one 1 star, the flattest
  chart) and Dav Pilkey again (12x1 star and 12x5 star, the polarized
  split the API docstring already cites).
- The names are buttons styled as inline links (button.pick with
  data-select, data-btn and data-id): one delegated click handler sets
  the card's select and fires its query button, guarded so a click
  before /authors resolves is a no-op.
- The suggestions are hardcoded to this dataset's results: a regenerated
  dataset would make them stale.
- Only web/index.html changed.
