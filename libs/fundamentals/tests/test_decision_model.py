from pathlib import Path

from newsagent.fundamentals.decision_model import NewsDecisionModel


def test_decision_model_nli_parsing():
    lbl, sc, conf = NewsDecisionModel._parse_nli_result(
        {
            "labels": [
                "negative financial impact",
                "neutral financial impact",
                "positive financial impact",
            ],
            "scores": [0.82, 0.12, 0.06],
        }
    )
    assert lbl == "negative"
    assert sc == -0.76
    assert conf == 0.82


def test_decision_model_cache_and_fallback(tmp_path: Path):
    dm = NewsDecisionModel(cache_db=tmp_path / "cache.db", enabled=False)
    arts = [
        {"title": "Nvidia beats estimates", "summary": "Strong growth"},
        {"title": "DOJ probes chip diversion", "summary": "Lawsuit risk"},
    ]
    out = dm.classify_batch(
        arts,
        fallback_scorer=lambda t, s: 0.6 if "beats" in t.lower() else -0.8,
    )
    assert out[0]["sentiment_label"] == "positive"
    assert out[0]["sentiment_source"] == "lexicon"
    assert out[1]["sentiment_label"] == "negative"
    assert out[1]["sentiment"] == -0.8
