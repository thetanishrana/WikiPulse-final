#!/usr/bin/env python3
"""Hadoop Streaming reducer: keep one row per event_id.

Input arrives sorted by key (`event_id<TAB>JSON`), so duplicates are adjacent. A dump has one row
per revision, so this only matters if the same dump file is passed twice, but it makes the output a
set of unique ids like the Spark job's. Standard library only.
"""
from __future__ import annotations

import io
import sys


def main() -> None:
    stdin = io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8", errors="replace", newline="\n")
    stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", newline="\n")
    last_key = None
    for line in stdin:
        key, _, value = line.rstrip("\n").partition("\t")
        if key != last_key:
            stdout.write(f"{key}\t{value}\n")
            last_key = key
    stdout.flush()


if __name__ == "__main__":
    main()
