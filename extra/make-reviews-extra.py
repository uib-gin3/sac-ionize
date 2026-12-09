#!/usr/bin/env python3
"""Generate extra/reviews-extra.csv, the synthetic reviews that make the
assignment's "2+ common edges" situation happen on this dataset.

The goodreads_etl_pipeline sample is author-centric: every user reviews the
books of a single author (103 of 107 users), so the maximum number of common
edges (authors) shared by two users is 1 and the recommendation question of
the assignment has no qualifying pair on the raw data.

This script adds 6 reviews between *existing* users and *existing* authors,
referencing real book_ids from dataset/book.csv, so that user pairs reach
2+ common edges with a non-empty symmetric difference (something to
recommend). The output CSV has the same 15 columns as dataset/reviews.csv.

Deterministic: no randomness, fixed user/author choices, and the book picked
per author is the one with most reviews in dataset/reviews.csv (ties broken
by book_id).
"""

import csv
from collections import defaultdict

DATASET_REVIEWS = "dataset/reviews.csv"
DATASET_BOOKS = "dataset/book.csv"
OUT = "extra/reviews-extra.csv"
NEXT_REVIEW_ID = 9000000000  # far above the real review_ids


def load_books():
    with open(DATASET_BOOKS) as f:
        books = list(csv.DictReader(f))
    by_author = defaultdict(list)
    for b in books:
        by_author[b["authors"]].append(b["book_id"])
    return by_author


def most_reviewed_book(author_id, by_author):
    """The book of this author with most reviews in the real dataset."""
    with open(DATASET_REVIEWS) as f:
        reviews = [r for r in csv.DictReader(f) if r["author_id"] == author_id]
    counts = defaultdict(int)
    for r in reviews:
        counts[r["book_id"]] += 1
    if counts:
        return max(counts, key=lambda b: (counts[b], -int(b)))
    if by_author[author_id]:
        return by_author[author_id][0]
    raise SystemExit(f"author {author_id} has no books anywhere")


# (user_id, author_id) pairs of NEW edges; all users and authors exist in the
# dataset. They create 4+ user pairs with 2 common edges:
#   5766440  {33280}          + 585, 25864      -> {33280, 585, 25864}
#   6871301  {33280}          + 585, 19790984   -> {33280, 585, 19790984}
#   108765121 {585, 25864}    + 19790984        -> {585, 25864, 19790984}
#   85788912  {19790984, 18117205} + 25864      -> {19790984, 18117205, 25864}
NEW_EDGES = [
    ("5766440", "585"),
    ("5766440", "25864"),
    ("6871301", "585"),
    ("6871301", "19790984"),
    ("108765121", "19790984"),
    ("85788912", "25864"),
]

HEADER = [
    "review_id", "user_id", "book_id", "author_id", "review_text",
    "review_rating", "review_votes", "spoiler_flag", "spoiler_state",
    "review_added_date", "review_updated_date", "review_read_count",
    "comments_count", "review_url", "record_create_timestamp",
]


def main():
    by_author = load_books()
    rows = []
    for i, (user_id, author_id) in enumerate(NEW_EDGES):
        book_id = most_reviewed_book(author_id, by_author)
        rows.append({
            "review_id": str(NEXT_REVIEW_ID + i),
            "user_id": user_id,
            "book_id": book_id,
            "author_id": author_id,
            "review_text": (
                "Synthetic review (extra/reviews-extra.csv) connecting two "
                "readers of this author for the common-edges recommendation "
                "demo of the assignment."
            ),
            "review_rating": "4",
            "review_votes": "0",
            "spoiler_flag": "false",
            "spoiler_state": "none",
            "review_added_date": "Wed Feb 19 18:36:17 -0800 2020",
            "review_updated_date": "Wed Feb 19 18:36:17 -0800 2020",
            "review_read_count": "1",
            "comments_count": "0",
            "review_url": f"https://www.goodreads.com/review/show/{NEXT_REVIEW_ID + i}",
            "record_create_timestamp": "2020-02-19 21:38:16.690535",
        })
    with open(OUT, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=HEADER)
        w.writeheader()
        w.writerows(rows)
    print(f"wrote {len(rows)} synthetic reviews to {OUT}")


if __name__ == "__main__":
    main()
