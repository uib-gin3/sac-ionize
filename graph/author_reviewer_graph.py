#!/usr/bin/env python3
"""Author-reviewer graph with RDD primitives (assignment deliverable).

Reads the goodreads reviews from Ozone and, using RDD primitives only (no
DataFrames, no SQL), builds the bipartite graph between authors and
reviewers: an edge (author, user) exists when the user reviewed a book by
that author.

Answers the three questions of the assignment:

  Q1  distribution of reviewers per author  -> distinct users per author
  Q2  how many reviews does an author have  -> reviews per author (edges
      counted with multiplicity)
  Q3  recommendation for a user with 2+ common edges with another user ->
      two users share "common edges" when both are connected to the same
      authors (common neighbours in the bipartite graph). For every pair of
      users sharing >= --k common edges, recommend each user the authors the
      other one reviews and it does not (collaborative filtering on the
      graph). The raw sample never reaches 2 common edges (users review a
      single author), so the pair computation runs on the augmented edge
      list (dataset + extra/reviews-extra.csv, the synthetic reviews that
      create the situation).

Everything is saved under ofs://om/goodreads/graph/ as plain text.

Usage:
  spark-submit --master spark://spark-master:7077 author_reviewer_graph.py \
      [--k 2] [--out ofs://om/goodreads/graph]
"""

import argparse
import csv
import itertools
import statistics

from pyspark import SparkContext

DATASET_URI = "ofs://om/goodreads/dataset/reviews.csv"
EXTRA_URI = "ofs://om/goodreads/dataset-extra/reviews-extra.csv"

FIELDS_PER_REVIEW = 15  # review_id, user_id, book_id, author_id, ...


def parse_review(line):
    """One CSV line -> (author_id, user_id); None for header/broken lines.

    csv.reader handles the quoted commas of the review text column.
    """
    row = next(csv.reader([line]))
    if len(row) != FIELDS_PER_REVIEW or row[0] == "review_id":
        return None
    return (row[3], row[1])  # (author_id, user_id)


def parse_rating(line):
    """One CSV line -> (author_id, rating) for the rating distributions."""
    row = next(csv.reader([line]))
    if len(row) != FIELDS_PER_REVIEW or row[0] == "review_id":
        return None
    return (row[3], int(row[5]))  # (author_id, review_rating 0..5)


def author_combinations(kv):
    """(author, users) -> [((user_a, user_b), author), ...] for every pair
    of reviewers of the same author: one common edge per pair."""
    author, users = kv
    users = sorted(users)
    return [((u1, u2), author) for u1, u2 in itertools.combinations(users, 2)]


def common_edge_pairs(edges, min_k):
    """((user_a, user_b), common_edge_count) for pairs sharing >= min_k
    common edges (common neighbouring authors), plus every pair with >= 1
    for context."""
    pairs = (edges
             .groupByKey()
             .flatMap(author_combinations)
             .groupByKey()
             .mapValues(len))
    return pairs, pairs.filter(lambda kv: kv[1] >= min_k)


def recommendations(qualifying, user_authors):
    """For each qualifying pair (u1, u2): the authors of u2 that u1 is not
    connected to (recommendation for u1) and vice versa."""
    left = (qualifying
            .map(lambda kv: (kv[0][0], (kv[0][1], kv[1])))
            .join(user_authors))                          # (u1, ((u2, k), s1))
    right = (left
             .map(lambda p: (p[1][0][0], (p[0], p[1][0][1], p[1][1])))
             .join(user_authors))                         # (u2, ((u1, k, s1), s2))
    return right.map(lambda p: (
        p[1][0][0],                    # u1
        p[0],                          # u2
        p[1][0][1],                    # k
        sorted(set(p[1][1]) - set(p[1][0][2])),   # recommendation for u1
        sorted(set(p[1][0][2]) - set(p[1][1])),   # recommendation for u2
    ))


def distribution_summary(counts):
    """Histogram + stats of a per-entity count RDD ((key, n) records)."""
    # 112 authors: the values fit in the driver comfortably.
    values = sorted(counts.collect())
    histogram = {}
    for n in values:
        histogram[n] = histogram.get(n, 0) + 1
    lines = [f"n_entities={len(values)}",
             f"min={min(values)}",
             f"median={statistics.median(values)}",
             f"mean={statistics.mean(values):.2f}",
             f"max={max(values)}",
             "# histogram: count -> number of entities with that count"]
    lines += [f"{n}\t{c}" for n, c in sorted(histogram.items())]
    return lines


def save(rdd, path):
    rdd.coalesce(1).saveAsTextFile(path)


def delete_output(sc, path):
    """saveAsTextFile refuses existing directories: clean up previous runs
    so the job is re-runnable (orchestration through the Hadoop FS API,
    the data work stays in RDD primitives)."""
    jvm = sc._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(
        jvm.java.net.URI.create(path), sc._jsc.hadoopConfiguration())
    fs.delete(jvm.org.apache.hadoop.fs.Path(path), True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--k", type=int, default=2,
                    help="minimum number of common edges for the "
                         "recommendation pairs (assignment: 2)")
    ap.add_argument("--out", default="ofs://om/goodreads/graph",
                    help="base URI for the outputs")
    args = ap.parse_args()
    out = args.out.rstrip("/")

    sc = SparkContext(appName="author-reviewer-graph")
    sc.setLogLevel("WARN")
    delete_output(sc, out)

    # ---- parse reviews (pure RDD primitives) -----------------------------
    dataset_reviews = (sc.textFile(DATASET_URI)
                       .map(parse_review)
                       .filter(lambda r: r is not None))
    extra_reviews = (sc.textFile(EXTRA_URI)
                     .map(parse_review)
                     .filter(lambda r: r is not None))
    all_reviews = dataset_reviews.union(extra_reviews)

    # reviews are not necessarily unique per (author, user): one user can
    # review several books of the same author, so edges get a weight.
    dataset_edges = (dataset_reviews
                     .map(lambda au: (au, 1))
                     .reduceByKey(lambda a, b: a + b))
    augmented_edges = (all_reviews
                       .map(lambda au: (au, 1))
                       .reduceByKey(lambda a, b: a + b))
    distinct_dataset_edges = dataset_edges.map(lambda kv: kv[0])
    user_authors = (augmented_edges
                    .map(lambda kv: (kv[0][1], kv[0][0]))
                    .groupByKey()
                    .mapValues(set))          # (user, {authors})

    # ---- save the graph ---------------------------------------------------
    save(dataset_edges.map(lambda kv: f"{kv[0][0]},{kv[0][1]},{kv[1]}"),
         f"{out}/edges")
    save(augmented_edges.map(lambda kv: f"{kv[0][0]},{kv[0][1]},{kv[1]}"),
         f"{out}/edges_extra")
    save(distinct_dataset_edges
         .groupByKey()
         .map(lambda kv: f"{kv[0]},{','.join(sorted(kv[1]))}"),
         f"{out}/adjacency")

    # ---- Q1: distribution of reviewers per author ------------------------
    reviewers_per_author = (distinct_dataset_edges
                            .groupByKey()
                            .mapValues(len))              # (author, n_users)
    save(reviewers_per_author.map(lambda kv: f"{kv[0]},{kv[1]}"),
         f"{out}/reviewers_per_author")
    hist1 = distribution_summary(reviewers_per_author.values())
    save(sc.parallelize(hist1), f"{out}/reviewers_per_author_distribution")

    # ---- Q2: how many reviews does an author have -------------------------
    reviews_per_author = dataset_reviews.map(lambda au: (au[0], 1)) \
                                        .reduceByKey(lambda a, b: a + b)
    save(reviews_per_author.map(lambda kv: f"{kv[0]},{kv[1]}"),
         f"{out}/reviews_per_author")
    hist2 = distribution_summary(reviews_per_author.values())
    save(sc.parallelize(hist2), f"{out}/reviews_per_author_distribution")

    # ---- ratings: per author and graph-wide (the webapp charts) -----------
    # Pure dataset only: the synthetic extra reviews must not pollute them.
    ratings = (sc.textFile(DATASET_URI)
               .map(parse_rating)
               .filter(lambda r: r is not None))
    ratings_per_author = (ratings
                          .map(lambda ar: (ar, 1))
                          .reduceByKey(lambda a, b: a + b))
    save(ratings_per_author.map(
            lambda kv: f"{kv[0][0]},{kv[0][1]},{kv[1]}"),
         f"{out}/ratings_per_author")
    ratings_graph = ratings.map(lambda ar: (ar[1], 1)) \
                           .reduceByKey(lambda a, b: a + b)
    save(ratings_graph.map(lambda kv: f"{kv[0]},{kv[1]}"),
         f"{out}/ratings_distribution")

    # ---- Q3: recommendation for users with >= k common edges -------------
    # Pure dataset: pairs with common edges (>= 1 for context). The report
    # needs to show that the raw sample never reaches k=2. Edges are
    # (author, user): grouping by author pairs up the author's reviewers.
    pure_pairs, pure_qualifying = common_edge_pairs(
        distinct_dataset_edges, args.k)
    save(pure_pairs.map(lambda kv: f"{kv[0][0]},{kv[0][1]},{kv[1]}"),
         f"{out}/common_pairs_pure")

    # Augmented dataset: the situation the assignment describes happens here.
    aug_pairs, aug_qualifying = common_edge_pairs(
        augmented_edges.map(lambda kv: kv[0]), args.k)
    save(aug_pairs.map(lambda kv: f"{kv[0][0]},{kv[0][1]},{kv[1]}"),
         f"{out}/common_pairs_augmented")
    recs = recommendations(aug_qualifying, user_authors).sortBy(lambda t: (t[0], t[1]))
    save(recs.map(lambda t: (
        f"{t[0]},{t[1]},common_edges={t[2]},"
        f"recommend_to_{t[0]}={','.join(t[3]) or '-'},"
        f"recommend_to_{t[1]}={','.join(t[4]) or '-'}"
    )), f"{out}/recommendations")

    # ---- driver-side summary (visible in the runner output) --------------
    n_reviews = dataset_reviews.count()
    n_reviews_aug = all_reviews.count()
    n_edges = dataset_edges.count()
    n_edges_aug = augmented_edges.count()
    q1_hist = {int(n): int(c) for n, c in
               (l.split("\t") for l in hist1[6:])}
    print(f"""
================ author-reviewer graph summary ================
reviews: {n_reviews} dataset + {n_reviews_aug - n_reviews} extra = {n_reviews_aug}
edges (author, user): {n_edges} dataset + {n_edges_aug - n_edges} extra = {n_edges_aug}
Q1 reviewers per author: {', '.join(hist1[:5])}
Q1 histogram: {q1_hist}
Q2 reviews per author: {', '.join(hist2[:5])}
Q3 (k>={args.k}) qualifying pairs on the pure dataset: {pure_qualifying.count()}
Q3 (k>={args.k}) qualifying pairs on the augmented data: {aug_qualifying.count()}
outputs saved under {out}/
================================================================""")

    sc.stop()


if __name__ == "__main__":
    main()
