"""Stability of gene selections across folds/seeds (BR-20)."""
import pytest

from ml.stability import jaccard, selection_frequency, stability_score


def test_jaccard_identical_is_one_disjoint_is_zero():
    assert jaccard({"a", "b"}, {"a", "b"}) == 1.0
    assert jaccard({"a", "b"}, {"c", "d"}) == 0.0
    assert jaccard({"a", "b", "c"}, {"b", "c", "d"}) == pytest.approx(2 / 4)
    assert jaccard(set(), set()) == 1.0                      # two empty selections agree


def test_stability_of_identical_selections_is_one():
    assert stability_score([{"a", "b"}] * 5) == 1.0
    assert stability_score([{"a"}, {"b"}, {"c"}]) == 0.0
    assert stability_score([{"a", "b"}, {"a", "c"}, {"a", "b"}]) == pytest.approx((1 / 3 + 1 + 1 / 3) / 3)


def test_stability_needs_two_selections():
    with pytest.raises(ValueError):
        stability_score([{"a"}])


def test_selection_frequency_sums_consistent_with_fold_count():
    selections = [{"a", "b"}, {"a", "c"}, {"a", "b", "d"}, {"a"}, {"b"}]
    freq = selection_frequency(selections)
    assert freq["a"] == pytest.approx(4 / 5) and freq["d"] == pytest.approx(1 / 5)
    assert sum(freq.values()) * len(selections) == pytest.approx(sum(len(s) for s in selections))
    assert list(freq) == sorted(freq, key=lambda g: (-freq[g], g))   # most stable first, ties by name
