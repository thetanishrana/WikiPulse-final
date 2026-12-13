"""History converter: MediaWiki history dump (TSV) -> Parquet `events/` table (Spark).

Converts the monthly dump files to TextEvent rows with the same filters as the live collector
(articles only, edits and page creations, hashed users) and writes them in the archiver's layout:
<output>/source=wikipedia/lang=<l>/date=<YYYY-MM-DD>/part-*.parquet. The rules live in
`batch/history_format.py` (plain Python, used by the MapReduce version); this file is the same
logic written with Spark DataFrame functions.

Writes to `data/events_history` by default, NOT to the live archive: the live and history ids differ
(`hist-<wiki>-<revision>` vs the stream's `meta.id`), so mixing them on overlapping days would count
those days twice. Point `eval.replay --input` and `batch.baselines --input` at this directory.

Run (needs JDK 17 or 21 and WIKIPULSE_SALT, see .env.example):
  python -m batch.history --input data/dumps/2026-11.dewiki.2026-11.tsv.bz2 \
      --start 2026-11-01 --end 2026-12-01
Check the column order against your file first: python -m batch.history_check columns <file>
"""
from __future__ import annotations

import argparse
import logging
import time
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from batch.history_format import (
    COL,
    DUMP_COLUMNS,
    ID_PREFIX,
    SOURCE,
    TS_PATTERN,
    USED_COLUMNS,
    check_columns,
    parse_bound,
)
from common.config import get_salt, load_config
from common.spark import build_spark

log = logging.getLogger("batch.history")

DEFAULT_OUTPUT = "data/events_history"
PARTITIONS = ["source", "lang", "date"]


def _blank_to_null(c: F.Column) -> F.Column:
    return F.when(c == "", F.lit(None)).otherwise(c)


def _unescape(c: F.Column) -> F.Column:
    """Same rule as history_format.unescape: backslash-t/-n/-r become the real characters."""
    for escaped, real in (("\\t", "\t"), ("\\n", "\n"), ("\\r", "\r")):
        c = F.replace(c, F.lit(escaped), F.lit(real))
    return c


def convert(
    raw: DataFrame,
    *,
    salt: str,
    langs: Iterable[str],
    start: str | None = None,
    end: str | None = None,
) -> DataFrame:
    """Text DataFrame (one dump line per row, column `value`) -> TextEvent rows.

    Output columns: the archiver's data columns plus the partition columns source, lang, date.
    """
    parts = F.split(F.col("value"), "\t", -1)  # limit -1 keeps trailing empty fields
    d = raw.select(
        F.size(parts).alias("n_fields"),
        *[F.try_element_at(parts, F.lit(COL[n] + 1)).alias(n) for n in USED_COLUMNS],
    )
    wiki = F.col("wiki_db")
    d = (
        d.where(F.col("n_fields") >= len(DUMP_COLUMNS))
        .where((F.col("event_entity") == "revision") & (F.col("event_type") == "create"))
        .where(F.col("page_namespace_historical") == "0")  # articles, at the time of the edit
        .where(wiki.endswith("wiki") & (F.length(wiki) > 4))
        .withColumn("lang", wiki.substr(F.lit(1), F.length(wiki) - 4))
        .where(F.col("lang").isin(list(langs)))
        .where(F.col("event_timestamp").rlike(TS_PATTERN))
        .withColumn(
            "event_time",
            F.concat(F.translate(F.substring("event_timestamp", 1, 19), " ", "T"), F.lit("Z")),
        )
    )
    if start:
        d = d.where(F.col("event_time") >= F.lit(parse_bound(start)))
    if end:
        d = d.where(F.col("event_time") < F.lit(parse_bound(end)))
    user = F.coalesce(
        _blank_to_null(F.col("event_user_text_historical")), _blank_to_null(F.col("event_user_text"))
    )
    title = F.coalesce(_blank_to_null(F.col("page_title_historical")), _blank_to_null(F.col("page_title")))
    bots = F.trim(F.col("event_user_is_bot_by_historical"))
    delta = F.col("revision_text_bytes_diff")
    d = d.where(F.col("revision_id").rlike("^[0-9]+$")).where(user.isNotNull() & title.isNotNull())
    out = d.select(
        F.concat(F.lit(ID_PREFIX + "-"), wiki, F.lit("-"), F.col("revision_id")).alias("event_id"),
        F.col("event_time"),
        F.col("event_time").alias("ingest_time"),
        F.translate(title, "_", " ").alias("topic"),
        F.lit(None).cast("string").alias("topic_id"),
        F.sha2(F.concat(F.lit(salt), user), 256).alias("user"),
        ((bots != "") & ~bots.rlike(r"^array\(\s*\)$")).alias("is_bot"),
        F.when(F.col("revision_parent_id").isin("", "0"), "new").otherwise("edit").alias("action"),
        F.when(delta.rlike("^-?[0-9]+$"), delta.cast("long")).cast("long").alias("size_delta"),
        _blank_to_null(_unescape(F.col("event_comment"))).alias("text"),
        F.lit(None).cast("string").alias("url"),
        F.lit(SOURCE).alias("source"),
        F.col("lang"),
        F.substring("event_time", 1, 10).alias("date"),
    )
    return out.dropDuplicates(["event_id"])  # a dump has one row per revision; this is insurance


def write_events(events: DataFrame, output: Path | str) -> None:
    """One file per (lang, date) partition, Hive layout, columns as in the archiver."""
    (
        events.repartition(F.col("lang"), F.col("date"))
        .write.mode("overwrite")
        .partitionBy(*PARTITIONS)
        .parquet(str(output))
    )


def sample_check(raw: DataFrame, n: int = 2000) -> list[str]:
    """Column sanity check on the first revision rows of the input (see history_format)."""
    lines = raw.where(F.col("value").contains("\trevision\t")).limit(n).collect()
    return check_columns([r["value"].split("\t") for r in lines])


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--input", nargs="+", required=True, help="dump .tsv.bz2 file(s) or globs")
    p.add_argument("--output", default=DEFAULT_OUTPUT, help="Parquet events/ directory")
    p.add_argument("--lang", action="append", help="repeatable; default: languages in config.yaml")
    p.add_argument("--start", help="UTC date or datetime, inclusive")
    p.add_argument("--end", help="UTC date or datetime, exclusive")
    p.add_argument("--skip-column-check", action="store_true")
    args = p.parse_args()

    live = Path(cfg["archiver"]["output_dir"]).resolve()
    if Path(args.output).resolve() == live:
        raise SystemExit(f"refusing to write history into the live archive {live}")
    langs = args.lang or cfg["sources"]["wikipedia"]["languages"]

    t0 = time.monotonic()
    spark = build_spark(cfg, "wikipulse-history")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")  # re-runs touch only their partitions
    raw = spark.read.text(args.input)
    if not args.skip_column_check:
        problems = sample_check(raw)
        if problems:
            raise SystemExit("dump columns look wrong:\n  " + "\n  ".join(problems))
    events = convert(raw, salt=get_salt(cfg), langs=langs, start=args.start, end=args.end)
    write_events(events, args.output)

    back = spark.read.parquet(args.output)
    for row in back.groupBy("lang").count().orderBy("lang").collect():
        log.info("lang=%s rows=%d", row["lang"], row["count"])
    span: Any = back.agg(F.min("event_time"), F.max("event_time")).first()
    log.info("event_time %s .. %s", span[0], span[1])
    log.info("done in %.1f s -> %s", time.monotonic() - t0, args.output)
    spark.stop()


if __name__ == "__main__":
    main()
