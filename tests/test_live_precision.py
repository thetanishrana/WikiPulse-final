import pandas as pd

from eval.live_precision import by_group, precision_row, split_by_filter

SAMPLE = pd.DataFrame({
    "lang": ["en", "en", "en", "de"], "topic": ["A", "B", "C", "D"],
    "first_window": ["2026-12-09T10:00:00Z", "2026-12-09T11:00:00Z", "2026-12-09T12:00:00Z", "2026-12-09T13:00:00Z"],
})
UNFILTERED_FIRST = {("en", "A"): "2026-12-09T10:00:00Z",      # same first window with and without the filter
                    ("en", "B"): "2026-12-09T10:30:00Z"}      # without the filter it would have alerted earlier: the filter delayed it
# C and D would not have alerted at all without the filter ("new")


def test_topics_are_split_by_what_the_same_events_do_without_the_filter():
    assert split_by_filter(SAMPLE, UNFILTERED_FIRST).tolist() == ["same", "delayed", "new", "new"]


def test_precision_counts_real_over_real_plus_not_event_and_reports_unsure_separately():
    r = precision_row(pd.Series(["real", "not", "not", "unsure", "unsure"]))
    assert (r["real"], r["not_event"], r["unsure"], r["judged"]) == (1, 2, 2, 3)
    assert r["precision"] == round(1 / 3, 4) and r["ci95"][0] < 0.3333 < r["ci95"][1]


def test_a_group_with_nothing_judged_has_no_precision():
    assert precision_row(pd.Series(["unsure", "unsure"]))["precision"] is None


def test_the_groups_are_all_english_same_delayed_and_new():
    labels = pd.DataFrame({"lang": ["en", "en", "en", "de"], "topic": ["A", "B", "C", "D"], "label": ["real", "not", "real", "unsure"]})
    g = by_group(labels, SAMPLE, split_by_filter(SAMPLE, UNFILTERED_FIRST))
    assert g["all"]["topics"] == 4 and g["english"]["topics"] == 3
    assert (g["same first window"]["real"], g["same first window"]["topics"]) == (1, 1)
    assert (g["delayed by the filter"]["not_event"], g["delayed by the filter"]["topics"]) == (1, 1)
    assert g["no alert without the filter"]["topics"] == 2
