"""Majority-class baseline on the ML cohort (BR-17), logged to MLflow: what any model must beat.

    python -m ml.baseline          # make baseline
"""
import json
import os

import numpy as np

from ml.split import (exclude_small_classes, fold_class_coverage, majority_class_baseline,
                      majority_class_fold_accuracy, patient_stratified_folds)

MIN_PARTICIPANTS = int(os.environ.get("MIN_PARTICIPANTS_PER_CLASS", "20"))
N_SPLITS = int(os.environ.get("N_SPLITS", "5"))
SEED = int(os.environ.get("SEED", "42"))


def main() -> None:
    import mlflow

    from sklearn.metrics import balanced_accuracy_score, f1_score

    from ml.data_access import GOLD, SILVER, current_snapshot_id, get_spark, read_table
    from ml.tracking import start_run

    spark = get_spark("baseline", principal="svc_ml")
    cohort_table = f"{GOLD}.ml_cohort"
    snapshot = current_snapshot_id(spark, f"{SILVER}.expression_long")
    cohort_snapshot = current_snapshot_id(spark, cohort_table)
    meta = (read_table(spark, cohort_table, cohort_snapshot).where("in_cohort")
            .select("sample_id", "participant_id", "project_id").toPandas().set_index("sample_id").sort_index())
    spark.stop()

    kept, excluded = exclude_small_classes(meta, MIN_PARTICIPANTS)
    folds = patient_stratified_folds(kept, N_SPLITS, SEED)
    accuracies = majority_class_fold_accuracy(kept, folds)
    labels = kept.project_id.to_numpy()
    balanced, macro_f1 = [], []
    for train, test in folds:
        predicted = np.full(len(test), kept.project_id.iloc[train].value_counts().index[0])
        balanced.append(balanced_accuracy_score(labels[test], predicted))
        macro_f1.append(f1_score(labels[test], predicted, average="macro", zero_division=0))
    coverage = fold_class_coverage(kept, folds)
    n_classes = kept.project_id.nunique()

    start_run(snapshot, SEED, {"model": "majority_class", "cohort_snapshot_id": cohort_snapshot,
                               "min_participants_per_class": MIN_PARTICIPANTS, "n_splits": N_SPLITS,
                               "n_samples": len(kept), "n_classes": n_classes, "n_excluded_samples": len(excluded)},
              run_name="baseline-majority")
    mlflow.log_metrics({"accuracy_mean": float(np.mean(accuracies)), "accuracy_std": float(np.std(accuracies)),
                        "accuracy_overall": majority_class_baseline(kept),
                        "balanced_accuracy_mean": float(np.mean(balanced)), "macro_f1_mean": float(np.mean(macro_f1))})
    mlflow.log_dict({"class_counts": kept.project_id.value_counts().to_dict(),
                     "excluded_classes": sorted(excluded.project_id.unique()),
                     "folds_missing_a_class": coverage.to_dict(orient="records")}, "cohort.json")
    run_id = mlflow.active_run().info.run_id
    mlflow.end_run()
    print(json.dumps({"run_id": run_id, "samples": len(kept), "classes": n_classes,
                      "excluded_classes": sorted(excluded.project_id.unique()),
                      "majority_accuracy_per_fold": [round(a, 4) for a in accuracies],
                      "balanced_accuracy_mean": round(float(np.mean(balanced)), 4),
                      "macro_f1_mean": round(float(np.mean(macro_f1)), 4),
                      "folds_missing_a_class": len(coverage)}, indent=2))


if __name__ == "__main__":
    main()
