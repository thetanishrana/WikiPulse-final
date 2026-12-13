"""Current Events portal parser -> `ground_truth/` Parquet (docs/CONTRACTS.md section 3, task T1).

Fetches each day's `Portal:Current events/<YYYY> <Month> <D>` wikitext through the MediaWiki API
and turns it into one row per linked article per day:
  date, title, lang ("en"), category (the page's bold section heading), text (the item's plain text)

Page format (checked on real pages): `'''Category'''` heading lines, then nested bullets
(`*`, `**`, ...). Links are `[[Target|label]]` or `[[Target#Section|label]]`; sources are external
`[https://... (Name)]` links, which are ignored. Links to namespaces, dates/years and countries are
dropped (lists live in config.yaml under `portal:`). A bullet that is only a link is an
ongoing-story label (e.g. "Gaza war"); its row's `text` equals the title.

Run: python -m eval.portal --start 2026-11-01 --end 2026-11-30   (both days inclusive)
"""
from __future__ import annotations

import argparse
import logging
import re
import time
from collections.abc import Callable, Iterable
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import requests

from common.http import get_json

log = logging.getLogger("eval.portal")

MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September",
          "October", "November", "December"]  # fixed English names, independent of the OS locale

HEADING = re.compile(r"^'''(.+?)'''\s*$")
COMMENT = re.compile(r"<!--.*?-->", re.DOTALL)
REF = re.compile(r"<ref[^>]*?(?:/>|>.*?</ref>)", re.DOTALL)
TAG = re.compile(r"</?[a-zA-Z][^>]*>")
EXTERNAL = re.compile(r"\[(?:https?:)?//[^\]]*\]")
ILL = re.compile(r"\{\{\s*ill\s*\|\s*([^|}]*)[^}]*\}\}", re.IGNORECASE)  # non-English article
TEMPLATE = re.compile(r"\{\{[^{}]*\}\}")
WIKILINK = re.compile(r"\[\[\s*([^\[\]|]+?)\s*(?:\|([^\[\]]*))?\]\]")
BOLD_ITALIC = re.compile(r"'{2,5}")


# ------------------------------------------------------------------ fetching


def portal_title(day: date, template: str) -> str:
    return template.format(year=day.year, month=MONTHS[day.month - 1], day=day.day)


def extract_pages(response: dict[str, Any]) -> dict[str, str | None]:
    """MediaWiki query response -> {page title: wikitext, or None if the page does not exist}."""
    out: dict[str, str | None] = {}
    for page in response.get("query", {}).get("pages", []):
        if page.get("missing") or not page.get("revisions"):
            out[page["title"]] = None
        else:
            out[page["title"]] = page["revisions"][0]["slots"]["main"]["content"]
    return out


def fetch_wikitext(
    days: list[date],
    cfg: dict[str, Any],
    *,
    user_agent: str,
    session: Any = None,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[date, str | None]:
    """Fetch the wikitext of each day's page, in small batches with retries and polite delays."""
    pc = cfg["portal"]
    session = session or requests.Session()
    titles = {portal_title(d, pc["title_template"]): d for d in days}
    result: dict[date, str | None] = {}
    batch = int(pc["batch_size"])
    ordered = list(titles)
    for i in range(0, len(ordered), batch):
        chunk = ordered[i : i + batch]
        params = {
            "action": "query", "prop": "revisions", "rvprop": "content", "rvslots": "main",
            "titles": "|".join(chunk), "format": "json", "formatversion": "2",
            "maxlag": str(pc["maxlag_seconds"]),
        }
        data = get_json(session, pc["api_url"], params, user_agent,
                        max_retries=int(pc["max_retries"]), sleep=sleep)
        pages = extract_pages(data)
        for title in chunk:
            result[titles[title]] = pages.get(title)
        if i + batch < len(ordered):
            sleep(float(pc["request_delay_seconds"]))
    return result



# ------------------------------------------------------------------- parsing


def normalize_title(raw: str) -> str:
    """Page title as MediaWiki stores it: spaces not underscores, first letter capitalised."""
    t = re.sub(r"\s+", " ", raw.replace("_", " ")).strip()
    return t[:1].upper() + t[1:]


def _is_excluded(title: str, cfg: dict[str, Any]) -> bool:
    pc = cfg["portal"]
    if ":" in title and title.split(":", 1)[0].strip().lower() in pc["excluded_namespaces"]:
        return True
    if title in set(pc["excluded_titles"]):
        return True
    return any(re.search(p, title) for p in pc["excluded_title_patterns"])


MEDIA_NAMESPACES = {"file", "image", "category"}  # shown as nothing in the rendered text


def _link_text(m: re.Match[str]) -> str:
    target = m.group(1)
    if ":" in target and target.split(":", 1)[0].strip().lower().lstrip(":") in MEDIA_NAMESPACES:
        return ""
    return m.group(2) if m.group(2) else target.split("#")[0]


def _plain_text(body: str) -> str:
    text = ILL.sub(r"\1", body)
    text = TEMPLATE.sub("", text)
    text = EXTERNAL.sub("", text)
    text = TAG.sub("", text)
    text = WIKILINK.sub(_link_text, text)
    return re.sub(r"\s+", " ", BOLD_ITALIC.sub("", text)).strip(" ,;")


def _is_label(body: str) -> bool:
    """A bullet with only links and punctuation: an ongoing-story label (e.g. "Gaza war"), not a news item."""
    rest = WIKILINK.sub("", ILL.sub("", EXTERNAL.sub("", TEMPLATE.sub("", body))))
    return not re.sub(r"[\s,;:.()\-–—]+", "", TAG.sub("", BOLD_ITALIC.sub("", rest)))


def parse_day(day: date, wikitext: str, cfg: dict[str, Any]) -> list[dict[str, Any]]:
    """One row per linked article for this day.

    The first news item that mentions an article supplies its text and category. A link-only bullet
    (an ongoing-story label) gives `text == title`; if the same article also appears in a real news
    item that day, that item replaces the label, so the row is only a label if it never was news.
    """
    lang = cfg["portal"]["lang"]
    wikitext = REF.sub("", COMMENT.sub("", wikitext))
    category: str | None = None
    rows: dict[str, dict[str, Any]] = {}
    for line in wikitext.splitlines():
        if m := HEADING.match(line):
            category = _plain_text(m.group(1))
            continue
        if not line.startswith("*"):
            continue
        body = line.lstrip("*").strip()
        text = _plain_text(body)
        label = _is_label(body)
        linkable = EXTERNAL.sub("", ILL.sub("", body))  # source links and non-English links are not articles
        for m in WIKILINK.finditer(TEMPLATE.sub("", linkable)):
            title = normalize_title(m.group(1).split("#")[0])
            if not title or _is_excluded(title, cfg):
                continue
            row_text = title if label else text
            if title in rows:
                if rows[title]["text"] == title and not label:  # a news item beats an earlier label
                    rows[title].update(category=category, text=row_text)
                continue
            rows[title] = {"date": day, "title": title, "lang": lang, "category": category, "text": row_text}
    return list(rows.values())


# ------------------------------------------------------------------- output


def write_ground_truth(rows: list[dict[str, Any]], days: Iterable[date], output_dir: Path | str) -> int:
    """Replace the rows for `days` in the ground_truth table, keeping all other days. Returns table size."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pa.schema([("date", pa.date32()), ("title", pa.string()), ("lang", pa.string()),
                        ("category", pa.string()), ("text", pa.string())])
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    target = out / "part-0.parquet"
    replaced = set(days)
    kept = [r for r in pq.read_table(target).to_pylist() if r["date"] not in replaced] if target.exists() else []
    merged = sorted(kept + rows, key=lambda r: (r["date"], r["title"]))
    tmp = target.with_suffix(".tmp")
    pq.write_table(pa.Table.from_pylist(merged, schema=schema), tmp, compression="snappy")
    tmp.replace(target)
    return len(merged)


def daterange(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def main() -> None:
    from common.config import get_user_agent, load_config

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--start", required=True, type=date.fromisoformat, help="first day, YYYY-MM-DD")
    p.add_argument("--end", required=True, type=date.fromisoformat, help="last day, inclusive")
    p.add_argument("--output", default=cfg["portal"]["output_dir"])
    args = p.parse_args()
    if args.end < args.start:
        p.error("--end must not be before --start")

    days = daterange(args.start, args.end)
    pages = fetch_wikitext(days, cfg, user_agent=get_user_agent(cfg))
    rows: list[dict[str, Any]] = []
    missing = [d for d in days if pages.get(d) is None]
    for d in days:
        if pages.get(d) is not None:
            rows += parse_day(d, pages[d], cfg)
    total = write_ground_truth(rows, days, args.output)
    log.info("%d days fetched, %d missing%s", len(days) - len(missing), len(missing),
             f" ({', '.join(map(str, missing))})" if missing else "")
    print(f"ground truth: {len(rows)} rows for {args.start}..{args.end} "
          f"({len({r['date'] for r in rows})} days with events); table now has {total} rows in {args.output}")


if __name__ == "__main__":
    main()
