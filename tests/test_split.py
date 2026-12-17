"""Patient-level splitting (BR-14), small classes (BR-16), majority baseline (BR-17). Pure Python."""
import numpy as np
import pandas as pd
import pytest

from ml.split import (exclude_small_classes, fold_class_coverage, majority_class_baseline,
                      majority_class_fold_accuracy, patient_stratified_folds)


def _meta(seed: int = 0) -> pd.DataFrame:
    """60 participants per big class, some with two samples (the cohort itself has one per participant,
    but the splitter must not rely on that), plus a class with only 4 participants."""
    rng = np.random.default_rng(seed)
    rows = []
    for project, n in (("TCGA-AAA", 60), ("TCGA-BBB", 60), ("TCGA-CCC", 30), ("TCGA-TINY", 4)):
        for p in range(n):
            participant = f"{project}-P{p:03d}"
            for v in range(1 + (rng.random() < 0.3)):
                rows.append({"sample_id": f"{participant}-0{v + 1}A", "participant_id": participant, "project_id": project})
    return pd.DataFrame(rows).set_index("sample_id")


def test_no_participant_in_both_train_and_test_for_every_fold():
    meta = _meta()
    folds = patient_stratified_folds(meta, n_splits=5, seed=42)
    assert len(folds) == 5
    for train, test in folds:
        assert not set(meta.participant_id.iloc[train]) & set(meta.participant_id.iloc[test])
    tested = np.concatenate([test for _, test in folds])
    assert sorted(tested) == list(range(len(meta)))           # every sample is tested exactly once


def test_small_class_is_excluded_with_reason_not_error():
    kept, excluded = exclude_small_classes(_meta(), min_participants=10)
    assert "TCGA-TINY" not in set(kept.project_id)
    assert set(excluded.project_id) == {"TCGA-TINY"} and set(excluded.reason) == {"too_few_participants"}
    assert len(kept) + len(excluded) == len(_meta())


def test_folds_are_deterministic_for_same_seed():
    meta = _meta()
    a, b = patient_stratified_folds(meta, 5, seed=7), patient_stratified_folds(meta, 5, seed=7)
    assert all(np.array_equal(x[1], y[1]) for x, y in zip(a, b))
    c = patient_stratified_folds(meta, 5, seed=8)
    assert not all(np.array_equal(x[1], y[1]) for x, y in zip(a, c))


def test_every_class_appears_in_each_test_fold_or_is_reported():
    meta = _meta()                                              # TINY has 4 participants: cannot fill 5 folds
    folds = patient_stratified_folds(meta, 5, seed=42)
    missing = fold_class_coverage(meta, folds)
    assert list(missing.columns) == ["fold", "project_id", "n_train", "n_test"]
    assert set(missing.project_id) == {"TCGA-TINY"} and (missing.n_test == 0).all()
    kept, _ = exclude_small_classes(meta, min_participants=10)
    assert fold_class_coverage(kept, patient_stratified_folds(kept, 5, seed=42)).empty


def test_majority_baseline_equals_the_largest_class_share():
    meta = pd.DataFrame({"project_id": ["A"] * 6 + ["B"] * 3 + ["C"] * 1})
    assert majority_class_baseline(meta) == pytest.approx(0.6)


def test_fold_majority_baseline_predicts_the_train_majority_on_test():
    meta = _meta()
    kept, _ = exclude_small_classes(meta, min_participants=10)
    folds = patient_stratified_folds(kept, 5, seed=42)
    accuracies = majority_class_fold_accuracy(kept, folds)
    assert len(accuracies) == 5
    assert all(0 < a < 0.5 for a in accuracies)                # AAA or BBB share, about 0.4


def _meta_with_tss() -> pd.DataFrame:
    meta = _meta()
    kept, _ = exclude_small_classes(meta, min_participants=10)
    # 6 sites per project, never shared across projects (TCGA: 712/712 TSS in one project)
    return kept.assign(tss=[f"{p[-3:]}{int(pid[-3:]) % 6}" for p, pid in zip(kept.project_id, kept.participant_id)])


def test_leave_tss_out_never_puts_a_site_on_both_sides():
    from ml.split import tss_grouped_folds

    meta = _meta_with_tss()
    folds = tss_grouped_folds(meta, n_splits=5, seed=42)
    for train, test in folds:
        assert not set(meta.tss.iloc[train]) & set(meta.tss.iloc[test])
        assert not set(meta.participant_id.iloc[train]) & set(meta.participant_id.iloc[test])
    assert sorted(np.concatenate([t for _, t in folds])) == list(range(len(meta)))
