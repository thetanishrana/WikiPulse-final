import json
from pathlib import Path

import pandas as pd
import pytest

from common.reverts import PATTERNS, drop_reverts, is_revert, revert_mask, spark_is_revert

CASES = json.loads((Path(__file__).parent / "fixtures" / "revert_summaries.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize(("lang", "text", "expected"), CASES)
def test_summaries_are_classified_as_expected(lang, text, expected):
    assert is_revert(lang, text) is expected


def test_only_the_four_tracked_languages_have_patterns():
    assert sorted(PATTERNS) == ["de", "en", "es", "fr"]
    assert is_revert("ja", "Reverted edits") is False


def test_pandas_gives_the_same_answers_as_plain_python():
    df = pd.DataFrame(CASES, columns=["lang", "text", "expected"])
    assert revert_mask(df).tolist() == df["expected"].tolist()
    assert len(drop_reverts(df)) == int((~df["expected"]).sum())


def test_spark_gives_the_same_answers_as_plain_python(spark):
    # The detector uses the Spark expression and the sweep uses pandas; if they ever disagree, the
    # sweep stops predicting the detector. Same summaries, same answers, including accents and capitals.
    from pyspark.sql import functions as F

    df = spark.createDataFrame([(i, lang, text) for i, (lang, text, _) in enumerate(CASES)], "i int, lang string, text string")
    got = {r.i: r.r for r in df.select("i", spark_is_revert(F.col("lang"), F.col("text")).alias("r")).collect()}
    wrong = [(CASES[i][0], CASES[i][1]) for i, expected in enumerate(c[2] for c in CASES) if got[i] is not expected]
    assert wrong == []


# ---- the patterns describe Wikipedia edit summaries only
OTHER_SOURCE = [("bluesky", "en", "Reverted: this take aged badly"), ("bluesky", "fr", "annulation de la modification, quelle histoire"),
                ("wikipedia", "en", "Reverted: this take aged badly")]


def test_a_post_from_another_source_is_never_a_revert():
    assert is_revert("en", "Reverted edits by x", "bluesky") is False
    assert is_revert("en", "Reverted edits by x", "wikipedia") is True
    assert is_revert("en", "Reverted edits by x") is True               # the default is Wikipedia


def test_pandas_applies_the_source_when_the_frame_has_one_and_assumes_wikipedia_when_it_does_not():
    df = pd.DataFrame(OTHER_SOURCE, columns=["source", "lang", "text"])
    assert revert_mask(df).tolist() == [False, False, True]
    assert revert_mask(df.drop(columns="source")).tolist() == [True, True, True]
    assert len(drop_reverts(df)) == 2


def test_spark_applies_the_source_like_python_and_pandas(spark):
    from pyspark.sql import functions as F

    df = spark.createDataFrame([(i, *row) for i, row in enumerate(OTHER_SOURCE)], "i int, source string, lang string, text string")
    got = {r.i: r.r for r in df.select("i", spark_is_revert(F.col("lang"), F.col("text"), F.col("source")).alias("r")).collect()}
    assert [got[i] for i in range(len(OTHER_SOURCE))] == [False, False, True]
    from streaming.detect import without_reverts

    assert sorted(r.i for r in without_reverts(df).select("i").collect()) == [0, 1]
