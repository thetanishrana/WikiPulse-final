"""Alert labeling tool: sample alerts to label, then score two labelers.

  python -m eval.labeling export --n 100 --seed 7 --out labels_template.csv
  python -m eval.labeling import --a neha.csv --b partner.csv
  python -m eval.labeling import --a neha.csv --b partner.csv --drop-unsure

Export samples one row per (lang, topic), using the topic's FIRST alert in the run
(first window in [--start, --end), UTC). Labels: real, not_event, unsure.

Default import rule: a topic's final label is the shared label if both agree, otherwise
"unsure". Precision = real / (real + not_event), "unsure" excluded, with a 95% Wilson
interval. Agreement and Cohen's kappa use all rows.

With --drop-unsure: rows where either labeler answered "unsure" are dropped first.
Agreement and kappa are computed on the remaining rows. A topic counts as real only if
both labelers said real; a real/not_event conflict counts as not_event.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import random
from collections import Counter
from urllib.parse import quote

LABELS = ("real", "not_event", "unsure")
FIELDS = ["topic", "lang", "url", "first_window", "score", "label", "notes"]

RULE_DEFAULT = "final label = shared label, else unsure; unsure excluded from precision"
RULE_DROP_UNSURE = (
    "rows where either labeler said unsure are dropped; "
    "a real/not_event conflict counts as not_event"
)


def first_alerts(alerts: list[dict], start: str, end: str) -> list[dict]:
    """Earliest alert per (lang, topic); keep topics whose first window is in [start, end)."""
    best: dict[tuple[str, str], dict] = {}
    for a in alerts:
        key = (a["lang"], a["topic"])
        if key not in best or a["window_start"] < best[key]["window_start"]:
            best[key] = a
    kept = [a for a in best.values() if start <= a["window_start"] < end]
    return sorted(kept, key=lambda a: (a["lang"], a["topic"]))


def sample_alerts(pool: list[dict], n: int, seed: int) -> list[dict]:
    return random.Random(seed).sample(pool, min(n, len(pool)))


def article_url(lang: str, topic: str) -> str:
    return f"https://{lang}.wikipedia.org/wiki/{quote(topic.replace(' ', '_'), safe='_(),:')}"


def to_row(a: dict) -> dict:
    return {
        "topic": a["topic"],
        "lang": a["lang"],
        "url": article_url(a["lang"], a["topic"]),
        "first_window": a["window_start"],
        "score": a["score"],
        "label": "",
        "notes": "",
    }


def normalize_label(raw: str) -> str:
    s = raw.strip().lower().replace(" ", "_").replace("-", "_")
    s = {"not_an_event": "not_event", "notevent": "not_event"}.get(s, s)
    if s not in LABELS:
        raise ValueError(f"bad label {raw!r}; use one of {LABELS}")
    return s


def agreement(a: list[str], b: list[str]) -> float:
    return sum(x == y for x, y in zip(a, b)) / len(a)


def cohen_kappa(a: list[str], b: list[str]) -> float:
    n = len(a)
    p_o = agreement(a, b)
    ca, cb = Counter(a), Counter(b)
    p_e = sum((ca[k] / n) * (cb[k] / n) for k in LABELS)
    return 1.0 if p_e == 1 else (p_o - p_e) / (1 - p_e)


def wilson(k: int, n: int, z: float = 1.96) -> tuple[float, float]:
    if n == 0:
        return (0.0, 0.0)
    p = k / n
    centre = p + z * z / (2 * n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    denom = 1 + z * z / n
    return ((centre - half) / denom, (centre + half) / denom)


def final_labels(a: list[str], b: list[str]) -> list[str]:
    return [x if x == y else "unsure" for x, y in zip(a, b)]


def drop_unsure_pairs(a: list[str], b: list[str]) -> tuple[list[str], list[str]]:
    """Keep only rows where neither labeler answered unsure."""
    kept = [(x, y) for x, y in zip(a, b) if x != "unsure" and y != "unsure"]
    return [x for x, _ in kept], [y for _, y in kept]


def precision(labels: list[str]) -> dict:
    real = labels.count("real")
    judged = real + labels.count("not_event")
    lo, hi = wilson(real, judged)
    return {
        "real": real,
        "not_event": labels.count("not_event"),
        "unsure": labels.count("unsure"),
        "judged": judged,
        "precision": real / judged if judged else 0.0,
        "ci95": [lo, hi],
    }


def read_labels(path: str) -> dict[tuple[str, str], str]:
    with open(path, newline="", encoding="utf-8-sig") as f:
        return {(r["lang"], r["topic"]): normalize_label(r["label"]) for r in csv.DictReader(f)}


def cmd_export(args: argparse.Namespace) -> None:
    from pymongo import MongoClient  # imported here so tests need no pymongo/Mongo

    coll = MongoClient(args.mongo_uri)[args.db]["alerts"]
    query: dict = {"run_id": args.run_id}
    if args.lang:
        query["lang"] = args.lang
    pool = first_alerts(list(coll.find(query, {"_id": 0})), args.start, args.end)
    rows = [to_row(a) for a in sample_alerts(pool, args.n, args.seed)]
    with open(args.out, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)
    print(f"pool: {len(pool)} topics; wrote {len(rows)} rows to {args.out}")


def cmd_import(args: argparse.Namespace) -> None:
    a, b = read_labels(args.a), read_labels(args.b)
    if a.keys() != b.keys():
        raise SystemExit("the two files do not contain the same topics")
    keys = sorted(a)
    la, lb = [a[k] for k in keys], [b[k] for k in keys]
    if args.drop_unsure:
        la, lb = drop_unsure_pairs(la, lb)
        finals = [x if x == y else "not_event" for x, y in zip(la, lb)]
        rule = RULE_DROP_UNSURE
    else:
        finals = final_labels(la, lb)
        rule = RULE_DEFAULT
    result = {
        "n": len(la),
        "agreement": agreement(la, lb),
        "kappa": cohen_kappa(la, lb),
        **precision(finals),
        "rule": rule,
    }
    print(json.dumps(result, indent=2))
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(result, f, indent=2)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    e = sub.add_parser("export")
    e.add_argument("--n", type=int, default=100)
    e.add_argument("--seed", type=int, default=7)
    e.add_argument("--run-id", default="live")
    e.add_argument("--lang", default=None)
    e.add_argument("--start", default="2026-12-01T00:00:00Z")
    e.add_argument("--end", default="2026-12-05T00:00:00Z")
    e.add_argument("--mongo-uri", default="mongodb://127.0.0.1:27017")
    e.add_argument("--db", default="wikipulse")
    e.add_argument("--out", default="labels_template.csv")
    e.set_defaults(fn=cmd_export)
    i = sub.add_parser("import")
    i.add_argument("--a", required=True)
    i.add_argument("--b", required=True)
    i.add_argument("--drop-unsure", action="store_true")
    i.add_argument("--out", default=None)
    i.set_defaults(fn=cmd_import)
    args = p.parse_args()
    args.fn(args)


if __name__ == "__main__":
    main()