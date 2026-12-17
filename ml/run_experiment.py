"""Cancer-type classification experiments on the ML cohort (Task 14), each configuration one MLflow
run whose results are also written to the `ml` tables (same run_id) for the Gold marts.

Two tiers (user decision 2026-11-29):
  fast (default, ~10 min)  majority baseline; anova/variance + logreg, anova + rf; each pipeline with
                           two splits: by patient (BR-14) and leave-TSS-out (BR-18: was it the site?)
  full (before the demo)   anova_l1 + logreg on both splits, and two extra seeds of anova + logreg
                           for selection stability across seeds (BR-20)

    python -m ml.run_experiment                  # make experiment
    python -m ml.run_experiment --tier full      # make experiment-full
"""
import argparse
import json
import time

import mlflow
import numpy as np
import pandas as pd

from ml.evaluate import class_top_genes, compute_metrics, confusion_frame, top_confusions
from ml.pipelines import make_pipeline
from ml.selection import fit_on_fold
from ml.split import fold_class_coverage, patient_stratified_folds, tss_grouped_folds
from ml.stability import selection_frequency, stability_score

TIERS = {
    "fast": [
        {"model": "majority", "selector": "none", "split": "patient"},
        {"model": "logreg", "selector": "anova", "split": "patient"},
        {"model": "logreg", "selector": "variance", "split": "patient"},
        {"model": "rf", "selector": "anova", "split": "patient"},
        {"model": "logreg", "selector": "anova", "split": "leave_tss_out"},
        {"model": "logreg", "selector": "variance", "split": "leave_tss_out"},
        {"model": "rf", "selector": "anova", "split": "leave_tss_out"},
    ],
    "full": [
        {"model": "logreg", "selector": "anova_l1", "split": "patient"},
        {"model": "logreg", "selector": "anova_l1", "split": "leave_tss_out"},
        {"model": "logreg", "selector": "anova", "split": "patient", "seed_offset": 1},
        {"model": "logreg", "selector": "anova", "split": "patient", "seed_offset": 2},
    ],
}
TOP_GENES_PER_CLASS = 25


def _folds(meta: pd.DataFrame, split: str, n_splits: int, seed: int):
    return (patient_stratified_folds if split == "patient" else tss_grouped_folds)(meta, n_splits, seed)


def _proba_in_class_order(fitted, X_test: np.ndarray, classes: list[str]) -> np.ndarray:
    """predict_proba columns follow the classes seen in training; a class missing from a train fold
    (possible with leave-TSS-out) gets probability 0."""
    proba = fitted.predict_proba(X_test)
    out = np.zeros((len(X_test), len(classes)))
    for j, cls in enumerate(fitted.classes_):
        out[:, classes.index(cls)] = proba[:, j]
    return out


def run_config(X: pd.DataFrame, meta: pd.DataFrame, config: dict, *, seed: int, n_splits: int, k: int) -> dict:
    """Cross-validate one configuration; returns everything the trackers need (no I/O here)."""
    started = time.monotonic()
    Xv, y, genes = X.to_numpy(), meta["project_id"].to_numpy(), list(X.columns)
    classes = sorted(set(y))
    folds = _folds(meta, config["split"], n_splits, seed)
    predicted, proba = np.empty(len(y), dtype=object), np.zeros((len(y), len(classes)))
    fold_of = np.empty(len(y), dtype=int)
    selections, per_fold = [], []
    for fold, (train, test) in enumerate(folds):
        if config["model"] == "majority":
            majority = pd.Series(y[train]).value_counts().index[0]
            predicted[test] = majority
            proba[np.ix_(test, [classes.index(majority)])] = 1.0
        else:
            fitted, chosen = fit_on_fold(make_pipeline(config["selector"], k, config["model"], seed), Xv, y, train, genes)
            predicted[test] = fitted.predict(Xv[test])
            proba[test] = _proba_in_class_order(fitted, Xv[test], classes)
            selections.append(set(chosen))
        fold_of[test] = fold
        m = compute_metrics(y[test], predicted[test], proba[test], classes)
        per_fold.append({key: m[key] for key in ("accuracy", "balanced_accuracy", "macro_f1")})

    pooled = compute_metrics(y, predicted, proba, classes)
    cm = confusion_frame(y, predicted, classes)
    importance = None
    if config["model"] != "majority" and config["split"] == "patient":
        final = make_pipeline(config["selector"], k, config["model"], seed).fit(Xv, y)   # for interpretation only
        importance = class_top_genes(final, genes, n=TOP_GENES_PER_CLASS)
    std = {f"{key}_std": float(np.std([f[key] for f in per_fold])) for key in per_fold[0]}
    return {
        "metrics": pooled, "std": std, "confusion": cm, "classes": classes, "folds": folds,
        "coverage": fold_class_coverage(meta, folds), "selections": selections,
        "stability": stability_score(selections) if len(selections) > 1 else None,
        "importance": importance, "fit_seconds": time.monotonic() - started,
        "predictions": pd.DataFrame({"fold": fold_of, "sample_id": meta.index, "true_project": y,
                                     "predicted_project": predicted.astype(str),
                                     "probability": proba.max(axis=1)}),
    }


def _track(X, meta, config, result, *, tier, seed, n_splits, k, snapshots) -> str:
    from ml.tracking import code_version, start_run
    from ml.write_back import write_ml_tables

    name = f"{config['model']}-{config['selector']}-{config['split']}-s{seed}"
    params = {"tier": tier, "model": config["model"], "selector": config["selector"], "split": config["split"],
              "k": k, "n_splits": n_splits, "n_samples": len(meta), "n_classes": len(result["classes"]),
              "top_variance_genes": X.shape[1], "cohort_snapshot_id": snapshots["cohort"]}
    run_id = start_run(snapshots["silver"], seed, params, run_name=name)
    m = result["metrics"]
    mlflow.log_metrics({"accuracy": m["accuracy"], "balanced_accuracy": m["balanced_accuracy"],
                        "macro_f1": m["macro_f1"], "roc_auc_ovr": m["roc_auc_ovr"], **result["std"],
                        **({"stability_jaccard": result["stability"]} if result["stability"] is not None else {}),
                        "fit_seconds": result["fit_seconds"]})
    class_metrics = pd.DataFrame([{"project_id": c, **v} for c, v in m["per_class"].items()])
    mlflow.log_text(class_metrics.to_csv(index=False), "class_metrics.csv")
    mlflow.log_text(top_confusions(result["confusion"], n=20).to_csv(index=False), "top_confusions.csv")
    mlflow.log_dict({"folds_missing_a_class": result["coverage"].to_dict(orient="records")}, "coverage.json")
    if result["selections"]:
        mlflow.log_dict(selection_frequency(result["selections"]), "selection_frequency.json")
    mlflow.end_run()

    confusion = result["confusion"].stack().rename("n").reset_index()
    confusion.columns = ["true_project", "predicted_project", "n"]
    selections = pd.DataFrame([{"fold": f, "seed": seed, "method": config["selector"], "gene_id": g}
                               for f, s in enumerate(result["selections"]) for g in sorted(s)],
                              columns=["fold", "seed", "method", "gene_id"])
    run = {"run_id": run_id, "run_name": name, "tier": tier, "split": config["split"], "model": config["model"],
           "selector": config["selector"], "k": k, "n_splits": n_splits, "seed": seed,
           "silver_snapshot_id": snapshots["silver"], "cohort_snapshot_id": snapshots["cohort"],
           "code_version": code_version(), "n_samples": len(meta), "n_classes": len(result["classes"]),
           "accuracy": m["accuracy"], "accuracy_std": result["std"]["accuracy_std"],
           "balanced_accuracy": m["balanced_accuracy"], "balanced_accuracy_std": result["std"]["balanced_accuracy_std"],
           "macro_f1": m["macro_f1"], "macro_f1_std": result["std"]["macro_f1_std"], "roc_auc_ovr": m["roc_auc_ovr"],
           "stability_jaccard": result["stability"], "fit_seconds": result["fit_seconds"]}
    write_ml_tables(run=run, class_metrics=class_metrics, confusion=confusion, selections=selections,
                    predictions=result["predictions"], importance=result["importance"])
    return run_id


def main() -> None:
    import subprocess
    import sys
    import tempfile

    from ml.matrix_cache import load_matrix

    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--tier", choices=["fast", "full", "all"], default="fast")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--folds", type=int, default=5)
    parser.add_argument("--k", type=int, default=200, help="genes kept by the selector")
    parser.add_argument("--top-variance", type=int, default=5000, help="genes in the modeling matrix")
    args = parser.parse_args()

    # The matrix comes from a child process (Spark, then its JVM exits): the model fits below run
    # without a JVM holding memory, and results go back through PyIceberg.
    with tempfile.TemporaryDirectory(prefix="matrix-") as cache:
        subprocess.run([sys.executable, "-m", "ml.matrix_cache", "--out", cache, "--top-variance",
                        str(args.top_variance)], check=True)
        X, meta = load_matrix(cache)
    snapshots = {"silver": meta.attrs["snapshot_id"], "cohort": meta.attrs["cohort_snapshot_id"]}
    print(f"matrix {X.shape[0]} samples x {X.shape[1]} genes, {meta.project_id.nunique()} classes", flush=True)
    tiers = ["fast", "full"] if args.tier == "all" else [args.tier]
    for tier in tiers:
        for config in TIERS[tier]:
            seed = args.seed + config.get("seed_offset", 0)
            result = run_config(X, meta, config, seed=seed, n_splits=args.folds, k=args.k)
            run_id = _track(X, meta, config, result, tier=tier, seed=seed, n_splits=args.folds, k=args.k,
                            snapshots=snapshots)
            m = result["metrics"]
            print(json.dumps({"run": f"{config['model']}-{config['selector']}-{config['split']}-s{seed}",
                              "run_id": run_id, "balanced_accuracy": round(m["balanced_accuracy"], 4),
                              "macro_f1": round(m["macro_f1"], 4), "accuracy": round(m["accuracy"], 4),
                              "roc_auc_ovr": round(m["roc_auc_ovr"], 4),
                              "stability": None if result["stability"] is None else round(result["stability"], 3),
                              "seconds": round(result["fit_seconds"])}), flush=True)


if __name__ == "__main__":
    main()
