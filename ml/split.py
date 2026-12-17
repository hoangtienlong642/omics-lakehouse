"""Train/test splitting at participant level (BR-14), small classes (BR-16), majority baseline (BR-17).

Folds are grouped by participant (no participant on both sides of a split, even if it has several
samples) and stratified by project, with a fixed seed recorded in MLflow.
"""
import numpy as np
import pandas as pd
from sklearn.model_selection import StratifiedGroupKFold

LABEL, GROUP = "project_id", "participant_id"


def exclude_small_classes(meta: pd.DataFrame, min_participants: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(kept, excluded): classes with fewer than `min_participants` participants are set aside with
    reason 'too_few_participants' (a class that cannot appear in every test fold gives unstable metrics)."""
    participants = meta.groupby(LABEL)[GROUP].nunique()
    small = participants[participants < min_participants].index
    excluded = meta[meta[LABEL].isin(small)].assign(reason="too_few_participants")
    return meta[~meta[LABEL].isin(small)], excluded


def patient_stratified_folds(meta: pd.DataFrame, n_splits: int, seed: int) -> list[tuple[np.ndarray, np.ndarray]]:
    """[(train positions, test positions)] over `meta`'s rows."""
    splitter = StratifiedGroupKFold(n_splits=n_splits, shuffle=True, random_state=seed)
    return list(splitter.split(np.zeros(len(meta)), meta[LABEL].to_numpy(), groups=meta[GROUP].to_numpy()))


def tss_grouped_folds(meta: pd.DataFrame, n_splits: int, seed: int) -> list[tuple[np.ndarray, np.ndarray]]:
    """Leave-TSS-out (BR-18, BQ-11): folds grouped by tissue source site, so a test sample's site
    was never seen in training. In TCGA every site belongs to one project (Task 10), so a model that
    learned "site fingerprints" instead of tissue biology loses accuracy here. Participants never
    span two sites, so patient separation (BR-14) still holds."""
    splitter = StratifiedGroupKFold(n_splits=n_splits, shuffle=True, random_state=seed)
    return list(splitter.split(np.zeros(len(meta)), meta[LABEL].to_numpy(), groups=meta["tss"].to_numpy()))


def fold_class_coverage(meta: pd.DataFrame, folds) -> pd.DataFrame:
    """Rows (fold, project_id, n_train, n_test) for every class missing from a fold's test set:
    reported, never silently ignored."""
    rows = []
    labels = meta[LABEL].to_numpy()
    for k, (train, test) in enumerate(folds):
        present = set(labels[test])
        for cls in sorted(set(labels) - present):
            rows.append({"fold": k, "project_id": cls, "n_train": int((labels[train] == cls).sum()), "n_test": 0})
    return pd.DataFrame(rows, columns=["fold", "project_id", "n_train", "n_test"])


def majority_class_baseline(meta: pd.DataFrame) -> float:
    """Accuracy of always predicting the most frequent class = that class's share."""
    return float(meta[LABEL].value_counts(normalize=True).iloc[0])


def majority_class_fold_accuracy(meta: pd.DataFrame, folds) -> list[float]:
    """Per fold: predict the train majority for every test sample (what a model must beat)."""
    labels = meta[LABEL].to_numpy()
    out = []
    for train, test in folds:
        majority = pd.Series(labels[train]).value_counts().index[0]
        out.append(float((labels[test] == majority).mean()))
    return out
