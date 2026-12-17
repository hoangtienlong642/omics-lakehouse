"""Gene selectors (BR-19) and fold-safe fitting (BR-15).

Every selector is a step of the model pipeline, so in cross-validation it only ever sees the train
fold: selecting genes on all samples before splitting leaks the test labels into the gene list.
"""
import numpy as np
from sklearn.base import BaseEstimator
from sklearn.feature_selection import SelectorMixin
from sklearn.pipeline import Pipeline
from sklearn.utils.validation import check_is_fitted, validate_data


class TopKVariance(SelectorMixin, BaseEstimator):
    """Unsupervised filter: the k features with the largest variance (ties: lower index first)."""

    def __init__(self, k: int = 1000):
        self.k = k

    def fit(self, X, y=None):
        X = validate_data(self, X, reset=True)
        variances = X.var(axis=0)
        order = np.lexsort((np.arange(X.shape[1]), -variances))   # by variance desc, then index
        self.support_ = np.zeros(X.shape[1], dtype=bool)
        self.support_[order[: self.k]] = True
        self.variances_ = variances
        return self

    def _get_support_mask(self):
        check_is_fitted(self, "support_")
        return self.support_


def _support(selector) -> np.ndarray:
    """Boolean mask over the ORIGINAL genes of the selector step. The step may be a small pipeline
    (scale -> select, or prefilter -> scale -> select): the masks of its selecting steps are composed,
    so genes kept by a second stage are mapped back through the first."""
    if not isinstance(selector, Pipeline):
        return selector.get_support()
    mask = None
    for _, step in selector.steps:
        if not hasattr(step, "get_support"):
            continue                                 # e.g. StandardScaler: keeps every column
        inner = step.get_support()
        if mask is None:
            mask = inner.copy()
        else:
            positions = np.flatnonzero(mask)
            mask[:] = False
            mask[positions[inner]] = True
    return mask


def selected_genes(fitted: Pipeline, gene_names: list[str]) -> list[str]:
    """Genes kept by the fitted pipeline's selector, in the input order."""
    mask = _support(fitted.named_steps["select"])
    return [g for g, keep in zip(gene_names, mask) if keep]


def fit_on_fold(pipeline: Pipeline, X: np.ndarray, y: np.ndarray, train: np.ndarray,
                gene_names: list[str]) -> tuple[Pipeline, list[str]]:
    """Fit on the train rows only; returns the fitted pipeline and the genes it selected."""
    fitted = pipeline.fit(X[train], y[train])
    return fitted, selected_genes(fitted, gene_names)
