#!/usr/bin/env python3
"""Hadoop Streaming mapper: MediaWiki history dump lines -> `event_id<TAB>TextEvent JSON`.

Same conversion as batch/history.py (rules in batch/history_format.py). Standard library only.
Settings come from the command line; the salt comes from the environment, never the command line:

  export WIKIPULSE_SALT=...
  -mapper "python3 mapper.py --langs de --start 2026-11-01 --end 2026-12-01"

Local test, same contract as Hadoop's shuffle:
  bzcat dump.tsv.bz2 | python3 batch/mr/mapper.py --langs de | LC_ALL=C sort | python3 batch/mr/reducer.py
"""
from __future__ import annotations

import argparse
import io
import json
import os
import sys

# Hadoop ships history_format.py next to this file (-files); from a checkout it is one level up.
_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [_HERE, os.path.dirname(_HERE)]

from history_format import convert_line, parse_bound


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--langs", required=True, help="comma-separated, e.g. en,de")
    p.add_argument("--start", help="UTC date or datetime, inclusive")
    p.add_argument("--end", help="UTC date or datetime, exclusive")
    args = p.parse_args()
    salt = os.environ.get("WIKIPULSE_SALT")
    if not salt:
        sys.exit("WIKIPULSE_SALT is not set in the mapper's environment")

    kwargs = {
        "salt": salt,
        "langs": args.langs.split(","),
        "start": parse_bound(args.start) if args.start else None,
        "end": parse_bound(args.end) if args.end else None,
    }
    # newline="\n": a stray \r inside a field must not split a record.
    stdin = io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8", errors="replace", newline="\n")
    stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", newline="\n")
    for line in stdin:
        ev = convert_line(line, **kwargs)
        if ev is not None:
            stdout.write(f"{ev['event_id']}\t{json.dumps(ev, ensure_ascii=False, sort_keys=True)}\n")
    stdout.flush()


if __name__ == "__main__":
    main()
