"""Stability of gene selections (BR-20): a gene set is trustworthy when it is chosen again and again
across folds and seeds, not when it is the best set of one run. For k genes out of p, two random
selections have an expected Jaccard of about k / (2p - k) (k=200, p=5000: ~0.02), the floor to compare to."""
from itertools import combinations


def jaccard(a: set[str], b: set[str]) -> float:
    union = a | b
    return 1.0 if not union else len(a & b) / len(union)


def stability_score(selections: list[set[str]]) -> float:
    """Mean pairwise Jaccard over all pairs of selections."""
    if len(selections) < 2:
        raise ValueError("stability needs at least two selections")
    pairs = list(combinations(selections, 2))
    return sum(jaccard(a, b) for a, b in pairs) / len(pairs)


def selection_frequency(selections: list[set[str]]) -> dict[str, float]:
    """Share of selections that contain each gene, most frequent first (ties by gene id)."""
    counts: dict[str, int] = {}
    for selection in selections:
        for gene in selection:
            counts[gene] = counts.get(gene, 0) + 1
    n = len(selections)
    return {g: counts[g] / n for g in sorted(counts, key=lambda g: (-counts[g], g))}
