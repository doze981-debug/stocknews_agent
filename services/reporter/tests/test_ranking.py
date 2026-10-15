import pytest
from newsagent.reporter.ranking import (
    AUTHORITY_WEIGHTS,
    score,
    section_for,
    split_for_telegram,
    validate_summary,
)


def test_score_values():
    assert score(0.9, "official", 0, 2) == pytest.approx(0.9)
    assert score(0.9, "press", 2, 2) == pytest.approx(0.9 * 0.7 * 0.5)
    assert score(1.0, "research", 0, 5) == pytest.approx(0.9)
    assert score(1.0, "aggregator", 4, 2) == pytest.approx(0.5 * 0.25)


def test_score_unknown_authority_is_press_and_negative_age_clamped():
    assert score(1.0, "nope", 0, 2) == pytest.approx(AUTHORITY_WEIGHTS["press"])
    assert score(1.0, "official", -3, 2) == pytest.approx(1.0)


def test_score_rejects_non_positive_half_life():
    with pytest.raises(ValueError):
        score(1.0, "press", 1, 0)


@pytest.mark.parametrize(
    ("family", "section"),
    [
        ("institution", "official"),
        ("research", "research"),
        ("press", "press"),
        ("filing", "filing"),
        (None, "press"),
        ("unknown", "press"),
    ],
)
def test_section_for(family, section):
    assert section_for(family) == section


def test_validate_summary_rejects_json_and_fixes_citations():
    assert validate_summary('{"a":1}', 3) is None
    assert validate_summary("x [1] y [7]", 3) == "x [1] y"


@pytest.mark.parametrize(
    "text",
    [None, "", "   ", "[1] starts with a bracket", "  {not json", '"a json string"', "42", "[]"],
)
def test_validate_summary_rejects(text):
    assert validate_summary(text, 3) is None


def test_validate_summary_keeps_valid_citations_and_strips():
    assert validate_summary("  A [1][3], B [0] and C [4].  ", 3) == "A [1][3], B and C."
    assert validate_summary("Only [2] here", 0) == "Only here"


def test_split_for_telegram_respects_limit_after_escaping():
    text = "\n".join(f"- item {i} <b>&amp; stuff</b> " + "x" * 80 for i in range(200))
    chunks = split_for_telegram(text, limit=1000)
    assert len(chunks) > 1
    import html

    assert all(len(html.escape(c)) <= 1000 for c in chunks)
    assert "\n".join(chunks) == text


def test_split_for_telegram_short_text_single_chunk_and_long_line():
    assert split_for_telegram("hello", limit=100) == ["hello"]
    chunks = split_for_telegram("y" * 250, limit=100)
    assert all(len(c) <= 100 for c in chunks) and "".join(chunks) == "y" * 250
