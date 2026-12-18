"""Model metrics (BR-22) and the confusion matrix (BR-23, BQ-10)."""
import numpy as np
import pandas as pd
import pytest
from sklearn.metrics import f1_score

from ml.evaluate import compute_metrics, confusion_frame, top_confusions

CLASSES = ["A", "B", "C"]
Y_TRUE = np.array(["A", "A", "A", "B", "B", "C", "C", "C", "C", "A"])
Y_PRED = np.array(["A", "A", "B", "B", "C", "C", "C", "A", "C", "A"])


def _proba(pred):
    p = np.full((len(pred), 3), 0.1)
    p[np.arange(len(pred)), [CLASSES.index(c) for c in pred]] = 0.8
    return p


def test_macro_f1_matches_sklearn_on_known_example():
    m = compute_metrics(Y_TRUE, Y_PRED, _proba(Y_PRED), CLASSES)
    assert m["macro_f1"] == pytest.approx(f1_score(Y_TRUE, Y_PRED, average="macro"))
    assert m["accuracy"] == pytest.approx(0.7)
    assert m["balanced_accuracy"] == pytest.approx((3 / 4 + 1 / 2 + 3 / 4) / 3)
    assert 0.5 < m["roc_auc_ovr"] <= 1.0


def test_per_class_support_sums_to_n():
    per_class = compute_metrics(Y_TRUE, Y_PRED, _proba(Y_PRED), CLASSES)["per_class"]
    assert set(per_class) == set(CLASSES)
    assert sum(c["support"] for c in per_class.values()) == len(Y_TRUE)
    assert per_class["B"]["precision"] == pytest.approx(1 / 2) and per_class["B"]["recall"] == pytest.approx(1 / 2)


def test_confusion_rows_sum_to_support():
    cm = confusion_frame(Y_TRUE, Y_PRED, CLASSES)
    assert list(cm.index) == CLASSES and list(cm.columns) == CLASSES
    assert cm.sum(axis=1).to_dict() == pd.Series(Y_TRUE).value_counts().reindex(CLASSES).to_dict()
    assert cm.loc["C", "A"] == 1


def test_roc_auc_skips_a_class_missing_from_the_test_set_instead_of_crashing():
    y_true, y_pred = Y_TRUE[Y_TRUE != "B"], Y_PRED[Y_TRUE != "B"]
    m = compute_metrics(y_true, y_pred, _proba(y_pred), CLASSES)
    assert np.isfinite(m["roc_auc_ovr"]) and m["per_class"]["B"]["support"] == 0


def test_top_confusions_lists_off_diagonal_pairs_largest_first():
    pairs = top_confusions(confusion_frame(Y_TRUE, Y_PRED, CLASSES), n=10)
    assert list(pairs.columns) == ["true_project", "predicted_project", "n", "share_of_true"]
    assert set(map(tuple, pairs[["true_project", "predicted_project"]].to_numpy())) == {("A", "B"), ("B", "C"), ("C", "A")}
    assert (pairs.true_project != pairs.predicted_project).all()


# ---------------------------------------------------------------- write-back (Spark writes, Trino reads)

def test_write_ml_tables_roundtrip_row_counts():
    import uuid

    from ml.catalog import rest_catalog
    from ml.write_back import ML_TABLES, write_ml_tables
    from tests.helpers import trino_query

    suffix = uuid.uuid4().hex[:8]
    names = {key: f"iceberg.ml.test_{key}_{suffix}" for key in ML_TABLES}
    m = compute_metrics(Y_TRUE, Y_PRED, _proba(Y_PRED), CLASSES)
    run = {"run_id": "r1", "run_name": "test", "tier": "fast", "split": "patient", "model": "logreg",
           "selector": "anova", "k": 5, "n_splits": 2, "seed": 0, "silver_snapshot_id": 11, "cohort_snapshot_id": 22,
           "code_version": "abc", "n_samples": 10, "n_classes": 3, "accuracy": m["accuracy"], "accuracy_std": 0.01,
           "balanced_accuracy": m["balanced_accuracy"], "balanced_accuracy_std": 0.02, "macro_f1": m["macro_f1"],
           "macro_f1_std": 0.03, "roc_auc_ovr": m["roc_auc_ovr"], "stability_jaccard": 0.5, "fit_seconds": 1.5}
    class_metrics = pd.DataFrame([{"project_id": c, **v} for c, v in m["per_class"].items()])
    confusion = confusion_frame(Y_TRUE, Y_PRED, CLASSES).stack().rename("n").reset_index() \
        .rename(columns={"level_0": "true_project", "level_1": "predicted_project"})
    selections = pd.DataFrame({"fold": [0, 0, 1], "seed": 0, "method": "anova", "gene_id": ["G1", "G2", "G1"]})
    predictions = pd.DataFrame({"fold": [0] * 10, "sample_id": [f"S{i}" for i in range(10)], "true_project": Y_TRUE,
                                "predicted_project": Y_PRED, "probability": 0.8})
    importance = pd.DataFrame({"project_id": ["A", "A"], "gene_id": ["G1", "G2"], "importance": [2.0, 1.0], "rank": [1, 2]})
    try:
        write_ml_tables(run=run, class_metrics=class_metrics, confusion=confusion, selections=selections,
                        predictions=predictions, importance=importance, tables=names)
        write_ml_tables(run=run, class_metrics=class_metrics, confusion=confusion, selections=selections,
                        predictions=predictions, importance=importance, tables=names)   # rerun: replaced, not doubled
        counts = {k: trino_query(f"SELECT count(*) FROM {v}")[0][0] for k, v in names.items()}
        assert counts == {"runs": 1, "class_metrics": 3, "confusion": 9, "selected_features": 3, "predictions": 10,
                          "feature_importance": 2}
        assert trino_query(f"SELECT silver_snapshot_id, cohort_snapshot_id FROM {names['runs']}") == [[11, 22]]
    finally:
        catalog = rest_catalog("svc_ml")
        for name in names.values():
            identifier = name.removeprefix("iceberg.")
            if catalog.table_exists(identifier):
                catalog.purge_table(identifier)


def test_class_top_genes_finds_each_class_marker():
    """Gene i is high only in class i: the logistic coefficients must rank it first for that class."""
    from ml.evaluate import class_top_genes
    from ml.pipelines import make_pipeline

    rng = np.random.default_rng(0)
    y = np.repeat(CLASSES, 80)
    X = rng.normal(size=(240, 12))
    for i, c in enumerate(CLASSES):
        X[y == c, i] += 4.0
    genes = [f"G{i}" for i in range(12)]
    pipe = make_pipeline("anova", k=6, model="logreg", seed=0).fit(X, y)
    top = class_top_genes(pipe, genes, n=2)
    assert list(top.columns) == ["project_id", "gene_id", "importance", "rank"]
    firsts = top[top["rank"] == 1].set_index("project_id")["gene_id"].to_dict()
    assert firsts == {"A": "G0", "B": "G1", "C": "G2"}

    rf = make_pipeline("anova", k=6, model="rf", seed=0).fit(X, y)
    global_top = class_top_genes(rf, genes, n=3)
    assert set(global_top.project_id) == {"*"} and set(global_top.gene_id) <= set(genes[:6])



def test_matrix_cache_roundtrip_keeps_values_index_and_lineage(tmp_path):
    from ml.matrix_cache import load_matrix, save_matrix

    X = pd.DataFrame(np.arange(6, dtype=np.float32).reshape(3, 2), index=["S1", "S2", "S3"], columns=["G1", "G2"])
    meta = pd.DataFrame({"project_id": ["A", "B", "A"], "tss": ["x", "y", "x"]}, index=X.index)
    meta.attrs = {"snapshot_id": 11, "cohort_snapshot_id": 22}
    save_matrix(X, meta, tmp_path)
    X2, meta2 = load_matrix(tmp_path)
    pd.testing.assert_frame_equal(X, X2)
    pd.testing.assert_frame_equal(meta, meta2)
    assert meta2.attrs == {"snapshot_id": 11, "cohort_snapshot_id": 22} and X2.dtypes.iloc[0] == np.float32
