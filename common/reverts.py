"""Revert-like edit summaries: undoing, rolling back and vandalism cleanup.

On a page that suddenly looks busy, many of the edits are people undoing each other (an edit war, or
vandalism being cleaned up). They make the page look interesting without anything having happened: in the
Dec 1 to 6 archive 27% of the edits inside alert windows are revert-like, against 3% elsewhere. With
`detection.ignore_revert_edits` on, the detector does not count them.

The patterns below are the one definition, used three ways that must agree: plain Python (`is_revert`), pandas
(`revert_mask`, for the sweep) and Spark (`spark_is_revert`, for the detector). A test checks that all three
give the same answer on the same summaries. Only the four tracked languages have patterns; a language without
one is never treated as a revert. The patterns describe Wikipedia edit summaries, so they only apply to events whose
`source` is "wikipedia": a post from another source (say Bluesky, text in English) is never a revert.
"""
from __future__ import annotations

import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pandas as pd
    from pyspark.sql import Column

# Only syntax that Python's re and Java's regex (used by Spark) read the same way.
PATTERNS: dict[str, str] = {
    "en": r"\brevert(?:ed|ing|s)?\b|\bundid\b|\bundo(?:ing|ne)?\b|\brvv?\b|\brollback\b|\bvandal",
    "de": r"rückgängig|zurückgesetzt|\brevert|\bvandal|\brv\b",
    "es": r"\brevert|deshech[ao]|deshice|\bvandal|\brv\b",
    "fr": r"\brévoc|\brevoc|\brevert|\bvandal|\brv\b|annulation d(?:e la|es|e \d+) modifications?|annuler la modification",
}
_COMPILED = {lang: re.compile(pat, re.IGNORECASE) for lang, pat in PATTERNS.items()}


SOURCE = "wikipedia"   # the only source whose edit summaries the patterns describe


def is_revert(lang: str, text: str | None, source: str = SOURCE) -> bool:
    rx = _COMPILED.get(lang)
    return bool(source == SOURCE and rx and text and rx.search(text))


def revert_mask(df: pd.DataFrame, lang_col: str = "lang", text_col: str = "text", source_col: str = "source") -> pd.Series:
    """Boolean Series: True for edits whose summary is revert-like (pandas version of `is_revert`).

    A frame without a `source` column is taken to be all Wikipedia (the archive loaders for one language drop it).
    """
    import numpy as np
    import pandas as pd

    text = df[text_col].fillna("")
    out = np.zeros(len(df), dtype=bool)
    for lang, pat in PATTERNS.items():
        m = (df[lang_col] == lang).to_numpy()
        if source_col in df.columns:
            m &= (df[source_col] == SOURCE).to_numpy()
        if m.any():
            out[m] = text[m].str.contains(pat, case=False, regex=True).to_numpy(dtype=bool)
    return pd.Series(out, index=df.index)


def drop_reverts(df: pd.DataFrame) -> pd.DataFrame:
    """The events without their revert-like edits (pandas)."""
    return df[~revert_mask(df)]


def spark_is_revert(lang_col: Column, text_col: Column, source_col: Column | None = None) -> Column:
    """Boolean Spark column, True for revert-like summaries (Spark version of `is_revert`; null text is False).

    With `source_col`, only rows whose source is "wikipedia" can be reverts; without it every row is taken to be Wikipedia.
    """
    from pyspark.sql import functions as F

    cond = F.lit(False)
    for lang, pat in PATTERNS.items():
        cond = cond | ((lang_col == lang) & text_col.rlike("(?iu)" + pat))
    if source_col is not None:
        cond = cond & (source_col == SOURCE)
    return F.coalesce(cond, F.lit(False))
