"""Repo hygiene checks, run in CI and as local git hooks. Standard library only.

  python scripts/check_hygiene.py files            tracked files: no secrets
  python scripts/check_hygiene.py staged           same, for what is about to be committed

Exits 1 and prints every problem if anything fails.
"""
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

# Files that must never be tracked.
SECRET_PATH = re.compile(r"(^|/)(\.env|id_rsa[^/]*|[^/]+\.(pem|key|p12|pfx))$")
SECRET_PATH_OK = re.compile(r"(^|/)\.env\.example$")
# Obvious credentials inside tracked files.
SECRET_CONTENT = re.compile(
    r"AKIA[0-9A-Z]{16}"
    r"|-----BEGIN [A-Z ]*PRIVATE KEY-----"
    r"|gh[pousr]_[A-Za-z0-9]{36,}"
    r"|xox[abprs]-[A-Za-z0-9-]{10,}"
    r"|WIKIPULSE_SALT\s*=\s*[0-9a-fA-F]{16,}"
)
SKIP_CONTENT_SUFFIXES = {".parquet", ".png", ".jpg", ".gif", ".pdf", ".zip", ".gz"}


def check_paths(paths: list[str]) -> list[str]:
    problems = []
    for p in paths:
        if SECRET_PATH.search(p) and not SECRET_PATH_OK.search(p):
            problems.append(f"secret-looking file must not be committed: {p}")
    return problems


def check_contents(files: dict[str, str]) -> list[str]:
    return [
        f"possible secret in {path}: {m.group(0)[:12]}…"
        for path, text in files.items()
        if (m := SECRET_CONTENT.search(text))
    ]


def _git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def _read_all(paths: list[str]) -> dict[str, str]:
    out = {}
    for p in paths:
        f = Path(p)
        if f.suffix.lower() in SKIP_CONTENT_SUFFIXES or not f.is_file():
            continue
        try:
            out[p] = f.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
    return out


def main(argv: list[str]) -> int:
    cmd = argv[1] if len(argv) > 1 else ""
    problems: list[str] = []
    if cmd in {"files", "staged"}:
        listing = _git("ls-files") if cmd == "files" else _git("diff", "--cached", "--name-only", "--diff-filter=AM")
        paths = [p for p in listing.splitlines() if p]
        problems += check_paths(paths)
        problems += check_contents(_read_all(paths))
    else:
        print(__doc__)
        return 2
    for p in problems:
        print(f"FAIL: {p}")
    if not problems:
        print(f"hygiene ok ({cmd})")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
