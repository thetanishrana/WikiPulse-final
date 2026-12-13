import pytest

from eval.labeling import (
    agreement,
    article_url,
    cohen_kappa,
    drop_unsure_pairs,
    final_labels,
    first_alerts,
    normalize_label,
    precision,
    sample_alerts,
    wilson,
)


def alert(topic, ws, lang="en"):
    return {"lang": lang, "topic": topic, "window_start": ws, "score": 5.0}


def test_first_alerts_keeps_earliest_and_filters_range():
    alerts = [
        alert("A", "2026-12-02T10:00:00Z"),
        alert("A", "2026-12-01T09:00:00Z"),
        alert("B", "2026-11-30T05:00:00Z"),
        alert("B", "2026-12-02T05:00:00Z"),  # first alert is Nov 30
        alert("C", "2026-12-05T00:00:00Z"),  # end is exclusive
    ]
    out = first_alerts(alerts, "2026-12-01T00:00:00Z", "2026-12-05T00:00:00Z")
    assert [a["topic"] for a in out] == ["A"]
    assert out[0]["window_start"] == "2026-12-01T09:00:00Z"


def test_same_topic_in_two_languages_is_two_rows():
    alerts = [alert("X", "2026-12-01T01:00:00Z", "en"), alert("X", "2026-12-01T02:00:00Z", "de")]
    assert len(first_alerts(alerts, "2026-12-01T00:00:00Z", "2026-12-05T00:00:00Z")) == 2


def test_sample_is_deterministic():
    pool = [alert(str(i), "2026-12-01T00:00:00Z") for i in range(50)]
    assert sample_alerts(pool, 10, 7) == sample_alerts(pool, 10, 7)
    assert len(sample_alerts(pool, 100, 7)) == 50


def test_article_url():
    assert article_url("en", "Cade Klubnik") == "https://en.wikipedia.org/wiki/Cade_Klubnik"


def test_normalize_label():
    assert normalize_label(" Not Event ") == "not_event"
    with pytest.raises(ValueError):
        normalize_label("")


def test_kappa_perfect_and_known_case():
    a = ["real", "real", "not_event", "not_event"]
    assert cohen_kappa(a, a) == 1.0
    b = ["real", "not_event", "not_event", "not_event"]
    assert agreement(a, b) == 0.75
    assert cohen_kappa(a, b) == pytest.approx(0.5)


def test_wilson_40_of_100():
    lo, hi = wilson(40, 100)
    assert lo == pytest.approx(0.3094, abs=0.002)
    assert hi == pytest.approx(0.4980, abs=0.002)


def test_final_labels_and_precision_exclude_unsure():
    a = ["real", "real", "not_event", "unsure"]
    b = ["real", "not_event", "not_event", "unsure"]
    final = final_labels(a, b)
    assert final == ["real", "unsure", "not_event", "unsure"]
    p = precision(final)
    assert p["judged"] == 2 and p["precision"] == 0.5


def test_drop_unsure_pairs():
    a = ["real", "not_event", "not_event", "real"]
    b = ["real", "unsure", "not_event", "not_event"]
    assert drop_unsure_pairs(a, b) == (
        ["real", "not_event", "real"],
        ["real", "not_event", "not_event"],
    )