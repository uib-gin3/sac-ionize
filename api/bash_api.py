#!/usr/bin/env python3
# ionize-api-bash: the same queries as ionize-api, but answered live with
# bash tools (awk, cut, sort, uniq) over the raw goodreads CSVs instead of
# serving the precomputed RDD results.
#
# Python is only the glue: it validates, runs the shell pipelines
# (subprocess), joins the author/user display names from the dataset CSVs
# and returns JSON. The aggregations are the shell's work:
#
#   - fields 1-4 of reviews.csv are quote-safe, so cut/awk -F, reach them
#     directly; review_rating (field 6) sits after the quoted review_text,
#     so those pipelines run gawk with FPAT (quote-aware splitting).
#   - the recommendation machinery: distinct edges -> pairs of the users
#     of each author -> sort | uniq -c (common edges) -> >= k filter ->
#     symmetric difference of the two users' author sets, all in awk.
#
# No Redis, no jobs: the answers are fast enough to be synchronous —
# which is exactly the comparison with the spark engine.

import csv
import json
import os
import subprocess
import tempfile
import time

from bottle import Bottle, response, request

app = Bottle()

DATASET_DIR = os.environ.get("DATASET_DIR", "/dataset")
EXTRA_DIR = os.environ.get("EXTRA_DIR", "/extra")
REVIEWS = f"{DATASET_DIR}/reviews.csv"
# the pair machinery (common edges, recommendations) runs on the augmented
# data — raw + the synthetic reviews-extra.csv that makes the 2+ common
# edges situation happen — exactly like the spark API does; Q1, Q2 and the
# ratings stay pure (single file).
PAIR_FILES = f"'{REVIEWS}' '{EXTRA_DIR}/reviews-extra.csv'"

# gawk with FPAT splits a CSV line respecting the quoted fields
GAWK = "gawk -v FPAT='([^,]*)|(\\\"[^\\\"]*\\\")' "

# the universes for validation, computed once at startup (the query
# results themselves are always computed live)
_authors = set()
_users = set()


def sh(cmd, timeout=15):
    """Run a bash pipeline, return its stdout; raise on failure."""
    r = subprocess.run(["bash", "-c", cmd], capture_output=True, text=True,
                       timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"pipeline failed: {r.stderr.strip()[:200]}")
    return r.stdout


def sh_value(cmd):
    """Run a pipeline whose stdout is a single number."""
    out = sh(cmd).strip()
    return int(out) if out else 0


def load_names():
    """author_id/user_id -> display name (python glue, csv module)."""
    authors, users = {}, {}
    with open(f"{DATASET_DIR}/author.csv") as f:
        for row in csv.reader(f):
            if len(row) >= 2 and row[0] != "author_id":
                authors[row[0]] = row[1]
    with open(f"{DATASET_DIR}/user.csv") as f:
        for row in csv.reader(f):
            if len(row) >= 3 and row[0] != "user_id":
                users[row[0]] = row[2] or row[1]
    return authors, users


AUTHOR_NAMES, USER_NAMES = load_names()


def load_universes():
    """Which authors and users appear in reviews.csv (for validation)."""
    global _authors, _users
    out = sh(f"awk -F, 'FNR > 1 {{ a[$4]; u[$2] }} "
             f"END {{ for (x in a) print \"A\", x; "
             f"for (x in u) print \"U\", x }}' '{REVIEWS}'")
    for line in out.splitlines():
        kind, value = line.split()
        (_users if kind == "U" else _authors).add(value)


def named(entity_id, universe):
    return {"id": entity_id, "name": universe.get(entity_id, "")}


######################### the queries ########################################

def q_reviews_of_author(author_id):
    """Q2, parameterized: how many reviews does this author have."""
    n, distinct = sh(
        f"awk -F, -v a={author_id} 'FNR > 1 && $4 == a {{ n++; u[$2] }} "
        f"END {{ print n + 0, length(u) }}' '{REVIEWS}'").split()
    return {"author_id": author_id,
            "name": AUTHOR_NAMES.get(author_id, ""),
            "reviews": int(n),
            "distinct_reviewers": int(distinct)}


def q_reviewers_of_author(author_id):
    """Q1 for one author: the users connected to it."""
    users = sorted(sh(
        f"awk -F, -v a={author_id} 'FNR > 1 && $4 == a {{ print $2 }}' "
        f"'{REVIEWS}' | sort -u").split())
    return {"author_id": author_id,
            "name": AUTHOR_NAMES.get(author_id, ""),
            "distinct_reviewers": len(users),
            "reviewers": [named(u, USER_NAMES) for u in users]}


def q_reviewers_distribution(_param=None):
    """Q1: the reviewers-per-author distribution of the whole graph."""
    rows = []
    for line in sh(
            f"awk -F, 'FNR > 1 {{ print $4, $2 }}' '{REVIEWS}' | sort -u | "
            f"awk '{{ c[$1]++ }} END {{ for (a in c) print c[a] }}' | "
            f"sort -n | uniq -c").splitlines():
        entities, n = line.split()
        rows.append({"n": int(n), "entities": int(entities)})
    counts = [r["n"] for r in rows for _ in range(r["entities"])]
    stats = {"n_entities": len(counts), "min": min(counts),
             "median": _median(counts),
             "mean": round(sum(counts) / len(counts), 2),
             "max": max(counts)}
    return {"of": "distinct reviewers per author", **stats,
            "histogram": rows}


def _median(values):
    v = sorted(values)
    n = len(v)
    mid = n // 2
    return v[mid] if n % 2 else (v[mid - 1] + v[mid]) / 2


def q_ratings_of_author(author_id):
    """The selected author's 0-5 star histogram next to the graph-wide
    one (the webapp chart): one gawk pass computes both."""
    rows = sh(
        f"{GAWK} -v a={author_id} 'FNR > 1 {{ g[$6]++; "
        f"if ($4 == a) r[$6]++ }} "
        f"END {{ for (i = 0; i <= 5; i++) printf \"%d %d %d\\n\", "
        f"i, r[i] + 0, g[i] + 0 }}' '{REVIEWS}'")
    ratings, graph = [], []
    total = 0
    weighted = 0
    for line in rows.splitlines():
        rating, own, g = (int(x) for x in line.split())
        ratings.append({"rating": rating, "count": own})
        graph.append({"rating": rating, "count": g})
        total += own
        weighted += rating * own
    users = sorted(sh(
        f"awk -F, -v a={author_id} 'FNR > 1 && $4 == a {{ print $2 }}' "
        f"'{REVIEWS}' | sort -u").split())
    return {"author_id": author_id,
            "name": AUTHOR_NAMES.get(author_id, ""),
            "total_reviews": total,
            "average_rating": round(weighted / total, 2) if total else 0,
            "ratings": ratings,
            "graph": graph,
            "distinct_reviewers": len(users),
            "reviewers": [named(u, USER_NAMES) for u in users]}


def q_authors_over_reviews(n):
    """The query-driven picker: authors with more than n reviews."""
    rows = [{"id": a, "reviews": int(c)}
            for a, c in (line.split() for line in sh(
                f"awk -F, -v n={n} 'FNR > 1 {{ c[$4]++ }} "
                f"END {{ for (a in c) if (c[a] > n) print a, c[a] }}' "
                f"'{REVIEWS}'").splitlines())]
    for r in rows:
        r["name"] = AUTHOR_NAMES.get(r["id"], "")
    rows.sort(key=lambda r: (-r["reviews"], r["name"]))
    return {"more_than": n, "authors": rows,
            "note": "" if rows else f"no author has more than {n} reviews"}


def _pairs_pipeline(k, user=None):
    """The common-edges machinery (augmented data): distinct edges -> pairs
    of the users of each author -> count of common edges (sort | uniq -c)
    -> >= k filter (and optionally only the pairs of one user)."""
    pipe = (f"awk -F, 'FNR > 1 {{ print $4, $2 }}' {PAIR_FILES} | sort -u | "
            f"awk '{{ u[$1] = u[$1] \" \" $2 }} "
            f"END {{ for (a in u) {{ n = split(u[a], us, \" \"); "
            f"for (i = 1; i <= n; i++) "
            f"for (j = i + 1; j <= n; j++) print us[i], us[j] }} }}' | "
            f"sort | uniq -c | "
            f"awk -v k={k} '$1 >= k")
    if user:
        pipe += f" && ($2 == {user} || $3 == {user})"
    return pipe + " { print $2, $3, $1 }'"


def q_users_with_common_edges(k):
    """The query-driven picker for recommendations: users appearing in
    pairs sharing k or more common edges (2* of the assignment)."""
    agg = {}
    for line in sh(_pairs_pipeline(k)).splitlines():
        u1, u2, common = line.split()
        common = int(common)
        for u in (u1, u2):
            d = agg.setdefault(u, {"qualifying_pairs": 0,
                                   "max_common_edges": 0})
            d["qualifying_pairs"] += 1
            d["max_common_edges"] = max(d["max_common_edges"], common)
    users = [{"id": u, "name": USER_NAMES.get(u, ""), **d}
             for u, d in agg.items()]
    users.sort(key=lambda r: (-r["qualifying_pairs"], r["id"]))
    return {"at_least": k, "users": users,
            "note": "" if users else
            f"no pair shares {k} or more common edges on this data"}


def q_recommendations_for_user(user_id):
    """Q3, parameterized: the qualifying pairs of this user and what the
    graph recommends it — the symmetric difference of the two users'
    author sets, computed in awk."""
    pairs = sh(_pairs_pipeline(2, user=user_id))
    rec = ""
    if pairs.strip():
        with tempfile.NamedTemporaryFile("w", suffix=".pairs") as f:
            f.write(pairs)
            f.flush()
            # files 1-2: the augmented reviews build each user's author set
            # (distinct); file 3: the qualifying pairs — note FPAT splits on
            # commas, so the space-separated pair lines are split by hand
            rec = sh(
                f"{GAWK} -v me={user_id} '"
                f"ARGIND <= 2 {{ if (FNR > 1 && !seen[$2 SUBSEP $4]++) "
                f"ua[$2] = ua[$2] \" \" $4; next }} "
                f"{{ n3 = split($0, w, \" \"); "
                f"u1 = w[1]; u2 = w[2]; k = w[3]; "
                f"other = (u1 == me ? u2 : u1); "
                f"n1 = split(ua[me], A, \" \"); n2 = split(ua[other], B, \" \"); "
                f"delete has; for (i = 1; i <= n1; i++) has[A[i]] = 1; "
                f"r = \"\"; "
                f"for (i = 1; i <= n2; i++) "
                f"if (!(B[i] in has)) r = r (r == \"\" ? \"\" : \",\") B[i]; "
                f"print other, k, (r == \"\" ? \"-\" : r) }}' "
                f"{PAIR_FILES} {f.name}")
    out = []
    for line in rec.splitlines():
        other, k, authors = line.split(maxsplit=2)
        recommended = [] if authors == "-" else authors.split(",")
        out.append({"other_user": named(other, USER_NAMES),
                    "common_edges": int(k),
                    "recommended_authors": [named(a, AUTHOR_NAMES)
                                            for a in recommended]})
    out.sort(key=lambda p: p["other_user"]["id"])
    return {"user_id": user_id,
            "name": USER_NAMES.get(user_id, ""),
            "pairs": out,
            "note": "" if out else
            "no pair shares >= 2 common edges with this user"}


QUERIES = {
    "reviews_of_author": q_reviews_of_author,
    "reviewers_of_author": q_reviewers_of_author,
    "reviewers_distribution": q_reviewers_distribution,
    "recommendations_for_user": q_recommendations_for_user,
    "ratings_of_author": q_ratings_of_author,
    "authors_with_reviews_over": q_authors_over_reviews,
    "users_with_common_edges": q_users_with_common_edges,
}


def _entity(param, universe, kind):
    if not param:
        return None, (422, f"query needs {kind}")
    if param not in universe:
        return None, (404, f"unknown {kind} {param!r}")
    return param, None


def _threshold(param, default, minimum, name):
    if param is None or param == "":
        return default, None
    try:
        value = int(param)
    except (TypeError, ValueError):
        return None, (422, f"{name} must be an integer, got {param!r}")
    if value < minimum:
        return None, (422, f"{name} must be >= {minimum}")
    return value, None


def validate_param(query, param):
    if query in ("reviews_of_author", "reviewers_of_author"):
        return _entity(param, _authors, "author_id")
    if query == "ratings_of_author":
        return _entity(param, _authors, "author_id")
    if query == "recommendations_for_user":
        return _entity(param, _users, "user_id")
    if query == "authors_with_reviews_over":
        return _threshold(param, 2, 0, "n")
    if query == "users_with_common_edges":
        return _threshold(param, 2, 1, "k")
    return None, None  # reviewers_distribution takes no param


######################### the routes #########################################

@app.hook("before_request")
def start_clock():
    request.environ["REQUEST_START_TIME"] = time.time()


@app.hook("after_request")
def set_final_headers():
    """CORS: the webapp is served by ionize-api on :8000 and calls this
    engine cross-origin; plus the usual X-Response-Time signature."""
    response.set_header("Access-Control-Allow-Origin", "*")
    response.set_header("Access-Control-Allow-Headers", "Content-Type")
    start = request.environ.get("REQUEST_START_TIME")
    if start:
        response.set_header("X-Response-Time",
                            f"{time.time() - start:.4f}s")


def json_response(payload, status=200):
    response.status = status
    response.content_type = "application/json"
    return json.dumps(payload, indent=2)


@app.route("/query", method=["OPTIONS"])
def preflight():
    response.status = 200
    return ""


@app.get("/health")
def health():
    """
    "   curl localhost:8001/health
    "
    "   200 OK
    "   healthy (bash engine): 1651 reviews, 114 edges on disk
    """
    reviews = sh_value(f"awk 'END {{ print NR - 1 }}' '{REVIEWS}'")
    edges = sh_value(
        f"awk -F, 'FNR > 1 {{ print $4, $2 }}' '{REVIEWS}' | sort -u | wc -l")
    return (f"healthy (bash engine): {reviews} reviews, {edges} edges "
            f"computed live with awk")


@app.post("/query")
def query():
    """
    " Answer a query computing it live with bash tools: no queue, no
    " polling, no precomputed results — the pipeline runs per request.
    "
    "   curl -X POST localhost:8001/query \\
    "        -H 'Content-Type: application/json' \\
    "        -d '{"query": "reviews_of_author", "param": "17168715"}'
    "
    "   200 OK
    "   {"query": "reviews_of_author", "result": {"reviews": 39, ...},
    "    "timing": {"total_ms": 14}}
    """
    started = request.environ.get("REQUEST_START_TIME", time.time())

    try:
        body = request.json
        if not isinstance(body, dict):
            raise ValueError
    except Exception:
        return json_response({"error": "body must be a JSON object"}, 422)

    query_name = body.get("query")
    if query_name not in QUERIES:
        known = ", ".join(sorted(QUERIES))
        return json_response(
            {"error": f"unknown query {query_name!r}", "queries": known}, 422)

    param, error = validate_param(query_name, body.get("param"))
    if error:
        return json_response({"error": error[1]}, error[0])

    compute_started = time.time()
    try:
        result = QUERIES[query_name](param)
    except Exception as exc:
        return json_response({"error": str(exc)}, 500)
    return json_response({
        "query": query_name,
        "result": result,
        "timing": {
            "compute_ms": int((time.time() - compute_started) * 1000),
            "total_ms": int((time.time() - started) * 1000),
        },
    })


load_universes()
