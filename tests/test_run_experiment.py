"""The experiment runner on a small synthetic cohort (no Spark, no MLflow): out-of-fold predictions
cover every sample once, the baseline behaves like a baseline, leave-TSS-out keeps sites apart."""
import numpy as np
import pandas as pd

from ml.run_experiment import run_config


def _cohort():
    rng = np.random.default_rng(0)
    projects = np.repeat(["TCGA-AAA", "TCGA-BBB", "TCGA-CCC"], 60)
    X = rng.normal(size=(180, 40))
    for i, p in enumerate(["TCGA-AAA", "TCGA-BBB", "TCGA-CCC"]):
        X[projects == p, i] += 3.0
    ids = [f"S{i:03d}" for i in range(180)]
    meta = pd.DataFrame({"participant_id": [f"P{i:03d}" for i in range(180)], "project_id": projects,
                         "tss": [f"{p[-3:]}{i % 6}" for i, p in enumerate(projects)]}, index=ids)
    return pd.DataFrame(X.astype(np.float32), index=ids, columns=[f"G{i}" for i in range(40)]), meta


def test_out_of_fold_predictions_cover_every_sample_once():
    X, meta = _cohort()
    r = run_config(X, meta, {"model": "logreg", "selector": "anova", "split": "patient"}, seed=0, n_splits=3, k=5)
    assert len(r["predictions"]) == 180 and r["predictions"].sample_id.is_unique
    assert r["metrics"]["balanced_accuracy"] > 0.9 and len(r["selections"]) == 3
    assert r["importance"] is not None and set(r["importance"].project_id) == set(meta.project_id)


def test_majority_baseline_is_at_chance_level():
    X, meta = _cohort()
    r = run_config(X, meta, {"model": "majority", "selector": "none", "split": "patient"}, seed=0, n_splits=3, k=5)
    assert abs(r["metrics"]["balanced_accuracy"] - 1 / 3) < 1e-9 and r["selections"] == []


def test_leave_tss_out_run_has_no_interpretation_fit_and_keeps_sites_apart():
    X, meta = _cohort()
    r = run_config(X, meta, {"model": "rf", "selector": "anova", "split": "leave_tss_out"}, seed=0, n_splits=3, k=5)
    assert r["importance"] is None
    for train, test in r["folds"]:
        assert not set(meta.tss.iloc[train]) & set(meta.tss.iloc[test])
