#!/usr/bin/env python3
# ionize-api: REST API over the author-reviewer graph that the RDD job
# (graph/author_reviewer_graph.py) computed and saved. The style follows the
# sac-restad assignment API: bottle, resource routes, plain answers where it
# makes sense, meaningful status codes and docstrings with the curl.
#
# The queries used to be jobs: a bounded Redis queue consumed by worker
# threads, 202 + Location, polling, 503 + Retry-After, simulated latency
# (PROMPT.md interaction 7). With the results precomputed by the batch and
# served in ~2 ms the queue only added moving parts, so the API now answers
# directly — and the bash engine (api/bash_api.py) does exactly the same,
# which makes the two comparable.

import csv
import json
import os
import time

from bottle import Bottle, response, request

app = Bottle()

RESULTS_DIR = os.environ.get("RESULTS_DIR", "/results")
DATASET_DIR = os.environ.get("DATASET_DIR", "/dataset")
WEB_DIR = os.environ.get("WEB_DIR", "/web")


######################### the precomputed graph ##############################

class Graph:
    """The RDD job outputs (graph/results/*.txt) in memory, plus the names
    of authors and users from the dataset CSVs. Missing files mean the
    ./run-graph step has not run yet: the API still answers, it just says so."""

    def __init__(self):
        self.loaded = False
        self.edges = {}            # (author, user) -> review count
        self.adjacency = {}        # author -> [users]
        self.reviewers_per_author = {}   # author -> n distinct users
        self.reviews_per_author = {}     # author -> n reviews
        self.author_names = {}     # author -> name
        self.user_names = {}       # user -> display name
        self.stats = {}            # 'reviewers' / 'reviews' -> stats + histogram
        self.ratings = {}          # author -> {rating: count}
        self.ratings_graph = []    # [{rating, count}] graph-wide reference
        self.common_pairs = []     # [(u1, u2, k)] augmented
        self.recommendations = []  # dicts from recommendations.txt
        self.load()

    def load(self):
        try:
            self._load_names()
            self._load_results()
            self.loaded = True
        except (OSError, ValueError):
            self.loaded = False

    def _load_names(self):
        with open(f"{DATASET_DIR}/author.csv") as f:
            for row in csv.reader(f):
                if len(row) >= 2 and row[0] != "author_id":
                    self.author_names[row[0]] = row[1]
        with open(f"{DATASET_DIR}/user.csv") as f:
            for row in csv.reader(f):
                if len(row) >= 3 and row[0] != "user_id":
                    self.user_names[row[0]] = row[2] or row[1]

    def _load_results(self):
        with open(f"{RESULTS_DIR}/edges.txt") as f:
            for line in f:
                author, user, count = line.strip().split(",")
                self.edges[(author, user)] = int(count)
                self.adjacency.setdefault(author, []).append(user)
        for author, users in self.adjacency.items():
            self.adjacency[author] = sorted(users)
            self.reviewers_per_author[author] = len(users)
        with open(f"{RESULTS_DIR}/reviews_per_author.txt") as f:
            for line in f:
                author, count = line.strip().split(",")
                self.reviews_per_author[author] = int(count)
        for key, name in (("reviewers_per_author_distribution.txt", "reviewers"),
                          ("reviews_per_author_distribution.txt", "reviews")):
            stats, histogram = {}, []
            with open(f"{RESULTS_DIR}/{key}") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue
                    if "\t" in line:
                        n, c = line.split("\t")
                        histogram.append({"n": int(n), "entities": int(c)})
                    else:
                        k, v = line.split("=")
                        try:
                            stats[k] = float(v) if "." in v else int(v)
                        except ValueError:
                            stats[k] = v
            self.stats[name] = {"stats": stats, "histogram": histogram}
        with open(f"{RESULTS_DIR}/ratings_per_author.txt") as f:
            for line in f:
                author, rating, count = line.strip().split(",")
                self.ratings.setdefault(author, {})[int(rating)] = int(count)
        rows = []
        with open(f"{RESULTS_DIR}/ratings_distribution.txt") as f:
            for line in f:
                rating, count = line.strip().split(",")
                rows.append({"rating": int(rating), "count": int(count)})
        self.ratings_graph = sorted(rows, key=lambda r: r["rating"])
        with open(f"{RESULTS_DIR}/common_pairs_augmented.txt") as f:
            for line in f:
                u1, u2, k = line.strip().split(",")
                self.common_pairs.append((u1, u2, int(k)))
        with open(f"{RESULTS_DIR}/recommendations.txt") as f:
            for line in f:
                # u1,u2,common_edges=2,recommend_to_u1=a,b,recommend_to_u2=...
                fields = line.strip().split(",")
                to_list = lambda s: s.split(",") if s and s != "-" else []
                self.recommendations.append({
                    "user_a": fields[0], "user_b": fields[1],
                    "common_edges": int(fields[2].split("=", 1)[1]),
                    "recommended_to_a": to_list(fields[3].split("=", 1)[1]),
                    "recommended_to_b": to_list(fields[4].split("=", 1)[1]),
                })

    @property
    def n_edges(self):
        return len(self.edges) if self.loaded else 0

    def author_list(self):
        known = self.reviewers_per_author.keys()
        return [{"id": a, "name": self.author_names.get(a, "")}
                for a in sorted(known, key=lambda a: self.author_names.get(a, a))]

    def user_list(self):
        users = {u for (a, u) in self.edges}
        return [{"id": u, "name": self.user_names.get(u, "")}
                for u in sorted(users, key=lambda u: self.user_names.get(u, u))]


GRAPH = Graph()


######################### the queries ########################################

def q_reviews_of_author(author_id):
    """Q2, parameterized: how many reviews does this author have."""
    return {"author_id": author_id,
            "name": GRAPH.author_names.get(author_id, ""),
            "reviews": GRAPH.reviews_per_author[author_id],
            "distinct_reviewers": GRAPH.reviewers_per_author[author_id]}


def q_reviewers_of_author(author_id):
    """Q1 for one author: the users connected to it."""
    users = GRAPH.adjacency[author_id]
    return {"author_id": author_id,
            "name": GRAPH.author_names.get(author_id, ""),
            "distinct_reviewers": len(users),
            "reviewers": [{"id": u, "name": GRAPH.user_names.get(u, "")}
                          for u in users]}


def q_reviewers_distribution(_param=None):
    """Q1: the reviewers-per-author distribution of the whole graph."""
    stats = dict(GRAPH.stats["reviewers"]["stats"])
    stats["histogram"] = GRAPH.stats["reviewers"]["histogram"]
    return {"of": "distinct reviewers per author", **stats}


def q_ratings_of_author(author_id):
    """The selected author's review-rating histogram (0..5 stars) next to
    the graph-wide one: this is what makes the webapp chart different for
    every author (Dav Pilkey is 12x1-star + 12x5-star, most authors are
    5-star walls). Also carries the reviewer list."""
    counts = GRAPH.ratings.get(author_id, {})
    rows = [{"rating": r, "count": counts.get(r, 0)} for r in range(6)]
    total = sum(r["count"] for r in rows)
    average = (round(sum(r["rating"] * r["count"] for r in rows) / total, 2)
               if total else 0)
    users = GRAPH.adjacency.get(author_id, [])
    return {"author_id": author_id,
            "name": GRAPH.author_names.get(author_id, ""),
            "total_reviews": total,
            "average_rating": average,
            "ratings": rows,
            "graph": GRAPH.ratings_graph,
            "distinct_reviewers": len(users),
            "reviewers": [{"id": u, "name": GRAPH.user_names.get(u, "")}
                          for u in users]}


def q_authors_over_reviews(n):
    """The query-driven picker: authors with more than n reviews, with
    their counts, so the webapp list is a verified query result."""
    rows = [{"id": a, "name": GRAPH.author_names.get(a, ""), "reviews": c}
            for a, c in GRAPH.reviews_per_author.items() if c > n]
    rows.sort(key=lambda r: (-r["reviews"], r["name"]))
    return {"more_than": n, "authors": rows,
            "note": "" if rows else f"no author has more than {n} reviews"}


def q_users_with_common_edges(k):
    """The query-driven picker for recommendations: users that appear in
    at least one pair sharing k or more common edges (2* of the
    assignment), with how many qualifying pairs each one has."""
    agg = {}
    for u1, u2, common in GRAPH.common_pairs:
        if common >= k:
            for u in (u1, u2):
                d = agg.setdefault(u, {"qualifying_pairs": 0,
                                       "max_common_edges": 0})
                d["qualifying_pairs"] += 1
                d["max_common_edges"] = max(d["max_common_edges"], common)
    users = [{"id": u, "name": GRAPH.user_names.get(u, ""), **d}
             for u, d in agg.items()]
    users.sort(key=lambda r: (-r["qualifying_pairs"], r["id"]))
    return {"at_least": k, "users": users,
            "note": "" if users else
            f"no pair shares {k} or more common edges on this data"}


def _named(entity_id, universe):
    return {"id": entity_id, "name": universe.get(entity_id, "")}


def q_recommendations_for_user(user_id):
    """Q3, parameterized: the qualifying pairs of this user and what the
    graph recommends it (the other user's authors it does not know), with
    the display names of the other users and of the recommended authors."""
    pairs = []
    for rec in GRAPH.recommendations:
        if rec["user_a"] == user_id:
            other, recommended = rec["user_b"], rec["recommended_to_a"]
        elif rec["user_b"] == user_id:
            other, recommended = rec["user_a"], rec["recommended_to_b"]
        else:
            continue
        pairs.append({
            "other_user": _named(other, GRAPH.user_names),
            "common_edges": rec["common_edges"],
            "recommended_authors": [_named(a, GRAPH.author_names)
                                    for a in recommended],
        })
    return {"user_id": user_id,
            "name": GRAPH.user_names.get(user_id, ""),
            "pairs": pairs,
            "note": "" if pairs else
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
    """-> (normalized_param, (status, message) or None). Entity ids must
    exist (404), thresholds must be integers (422) and default sensibly."""
    if query in ("reviews_of_author", "reviewers_of_author"):
        return _entity(param, GRAPH.reviews_per_author, "author_id")
    if query == "ratings_of_author":
        return _entity(param, GRAPH.ratings, "author_id")
    if query == "recommendations_for_user":
        return _entity(param, GRAPH.user_names, "user_id")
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
    """Sac-restad style signature: how long the HTTP call took."""
    start = request.environ.get("REQUEST_START_TIME")
    if start:
        response.set_header("X-Response-Time",
                            f"{time.time() - start:.4f}s")


def json_response(payload, status=200):
    response.status = status
    response.content_type = "application/json"
    return json.dumps(payload, indent=2)


@app.get("/health")
def health():
    """
    "   curl localhost:8000/health
    "
    "   200 OK
    "   healthy, graph: 114 edges over 112 authors and 107 users
    """
    graph = (f"graph: {GRAPH.n_edges} edges over "
             f"{len(GRAPH.reviewers_per_author)} authors and "
             f"{len(GRAPH.user_list())} users (batch results, run "
             f"./run-graph to refresh)") if GRAPH.loaded \
        else "graph: no results yet (run ./run-graph)"
    return f"healthy, {graph}"


@app.get("/authors")
def authors():
    """
    " The authors of the graph with their names, for the pickers.
    "
    "   curl localhost:8000/authors
    """
    return json_response(GRAPH.author_list())


@app.get("/users")
def users():
    """
    " The reviewers (users) of the graph with their names.
    "
    "   curl localhost:8000/users
    """
    return json_response(GRAPH.user_list())


@app.post("/query")
def query():
    """
    " Answer a query of the assignment directly (the results are
    " precomputed by the RDD batch): no queue, no polling.
    "
    "   curl -X POST localhost:8000/query \\
    "        -H 'Content-Type: application/json' \\
    "        -d '{"query": "reviews_of_author", "param": "17168715"}'
    "
    "   200 OK
    "   {"query": "reviews_of_author", "result": {"reviews": 39, ...},
    "    "timing": {"total_ms": 2}}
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


@app.get("/")
@app.get("/index.html")
def index():
    """The static webapp that calls this API."""
    response.content_type = "text/html"
    return open(f"{WEB_DIR}/index.html", "rb").read()
