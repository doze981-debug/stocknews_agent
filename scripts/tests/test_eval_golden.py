import json
import sys
from pathlib import Path

import pytest
from newsagent.contracts.config import load_topics

# scripts/ is not a package: make eval_golden importable.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import eval_golden as eg

GOLDEN = Path(__file__).resolve().parents[2] / "tests" / "golden" / "articles.jsonl"
TOPICS = Path(__file__).resolve().parents[2] / "config" / "topics.yaml"


def test_pairwise_precision_half():
    # predicted pairs: (a,b) correct, (c,d) wrong -> 1/2
    pred = [{"a", "b"}, {"c", "d"}]
    true = [{"a", "b"}, {"c"}, {"d"}]
    assert eg.pairwise_precision(pred, true) == 0.5


def test_pairwise_precision_perfect():
    pred = [{"a", "b", "c"}, {"d"}]
    true = [{"a", "b", "c"}, {"d"}]
    assert eg.pairwise_precision(pred, true) == 1.0


def test_pairwise_precision_triple_partially_wrong():
    # pairs ab, ac, bc predicted; only ab truly same -> 1/3
    pred = [{"a", "b", "c"}]
    true = [{"a", "b"}, {"c"}]
    assert eg.pairwise_precision(pred, true) == pytest.approx(1 / 3)


def test_pairwise_precision_no_predicted_pairs_is_one():
    assert eg.pairwise_precision([{"a"}, {"b"}], [{"a", "b"}]) == 1.0


def test_precision_at_k_top_k_by_score():
    scores = {"a": 0.9, "b": 0.8, "c": 0.7, "d": 0.1}
    labels = {"a": True, "b": False, "c": True, "d": True}
    assert eg.precision_at_k(scores, labels, 2) == 0.5
    assert eg.precision_at_k(scores, labels, 3) == pytest.approx(2 / 3)


def test_precision_at_k_k_larger_than_n_uses_n():
    scores = {"a": 0.9, "b": 0.8}
    labels = {"a": True, "b": False}
    assert eg.precision_at_k(scores, labels, 10) == 0.5


def test_precision_at_k_empty_is_none():
    assert eg.precision_at_k({}, {}, 10) is None


def test_cluster_by_hamming_connected_components():
    hashes = {"a": 0b0000, "b": 0b0001, "c": 0b0011, "d": 2**40 - 1}
    clusters = eg.cluster_hashes(hashes, threshold=1)
    assert sorted(map(sorted, clusters)) == [["a", "b", "c"], ["d"]]


def test_golden_set_clusters_perfectly():
    rows = eg.load_rows(GOLDEN)
    assert len(rows) == 6
    result = eg.evaluate(rows, load_topics(TOPICS), use_llm=False)
    assert result["cluster_pairwise_precision"] == 1.0
    # keyword baseline ranks a1,a2,c1 first; with n=6 < 10, P@10 is the base rate 3/6
    assert result["precision_at_10"] == {"fed-rates": 0.5}


def test_main_exit_code_reflects_thresholds(capsys):
    rc = eg.main(["--topics", str(TOPICS), "--data", str(GOLDEN)])
    out = json.loads(capsys.readouterr().out)
    assert "cluster_pairwise_precision" in out
    assert rc == 1  # synthetic set: P@10 degenerates to base rate 0.5
    assert (rc == 0) == eg.passes(out)


def test_passes_thresholds():
    assert eg.passes({"cluster_pairwise_precision": 0.9, "precision_at_10": {"t": 0.7}})
    assert not eg.passes({"cluster_pairwise_precision": 0.89, "precision_at_10": {}})
    assert not eg.passes({"cluster_pairwise_precision": 1.0, "precision_at_10": {"t": 0.69}})
