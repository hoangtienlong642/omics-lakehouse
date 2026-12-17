"""Model evaluation (BR-22, BR-23): accuracy alone is not enough with 35 to 1,095 samples per class,
so every run reports balanced accuracy, macro-F1, one-vs-rest ROC-AUC, per-class precision/recall
and the confusion matrix (which cancer types are mistaken for which)."""
import numpy as np
import pandas as pd
from sklearn.metrics import (accuracy_score, balanced_accuracy_score, confusion_matrix, f1_score,
                             precision_recall_fscore_support, roc_auc_score)


def compute_metrics(y_true, y_pred, y_proba, classes: list[str]) -> dict:
    """`y_proba` columns are in `classes` order. ROC-AUC (one-vs-rest, macro) is averaged over the
    classes present in y_true: a class absent from a test set (leave-TSS-out can do that) has no AUC."""
    y_true, y_pred, y_proba = np.asarray(y_true), np.asarray(y_pred), np.asarray(y_proba)
    precision, recall, f1, support = precision_recall_fscore_support(y_true, y_pred, labels=classes, zero_division=0)
    aucs = [roc_auc_score(y_true == c, y_proba[:, i]) for i, c in enumerate(classes)
            if 0 < (y_true == c).sum() < len(y_true)]
    present = [c for c in classes if (y_true == c).any()]
    return {
        "accuracy": float(accuracy_score(y_true, y_pred)),
        "balanced_accuracy": float(balanced_accuracy_score(y_true, y_pred)),
        "macro_f1": float(f1_score(y_true, y_pred, labels=present, average="macro", zero_division=0)),
        "roc_auc_ovr": float(np.mean(aucs)) if aucs else float("nan"),
        "per_class": {c: {"precision": float(p), "recall": float(r), "f1": float(f), "support": int(s)}
                      for c, p, r, f, s in zip(classes, precision, recall, f1, support)},
    }


def confusion_frame(y_true, y_pred, classes: list[str]) -> pd.DataFrame:
    """Rows = true class, columns = predicted class, counts."""
    return pd.DataFrame(confusion_matrix(y_true, y_pred, labels=classes), index=classes, columns=classes)


def top_confusions(cm: pd.DataFrame, n: int = 15) -> pd.DataFrame:
    """Off-diagonal cells, largest first: the pairs BR-23 asks to explain biologically."""
    rows = [{"true_project": t, "predicted_project": p, "n": int(cm.loc[t, p]),
             "share_of_true": float(cm.loc[t, p] / cm.loc[t].sum()) if cm.loc[t].sum() else 0.0}
            for t in cm.index for p in cm.columns if t != p and cm.loc[t, p] > 0]
    frame = pd.DataFrame(rows, columns=["true_project", "predicted_project", "n", "share_of_true"])
    return frame.sort_values(["n", "true_project", "predicted_project"], ascending=[False, True, True]).head(n) \
        .reset_index(drop=True)


def class_top_genes(fitted, gene_names: list[str], n: int = 25) -> pd.DataFrame:
    """Most influential genes of a fitted pipeline (BR-21). Logistic regression: per class, the
    largest positive coefficients on standardised genes (genes that raise that class's score).
    Random forest: global impurity importance (project_id '*'), it has no per-class weights."""
    from ml.selection import selected_genes

    genes = np.array(selected_genes(fitted, gene_names))
    model = fitted.named_steps["model"]
    rows = []
    if hasattr(model, "coef_"):
        for cls, coef in zip(model.classes_, model.coef_):
            for rank, i in enumerate(np.argsort(-coef)[:n], start=1):
                rows.append({"project_id": str(cls), "gene_id": genes[i], "importance": float(coef[i]), "rank": rank})
    else:
        importance = model.feature_importances_
        for rank, i in enumerate(np.argsort(-importance)[:n], start=1):
            rows.append({"project_id": "*", "gene_id": genes[i], "importance": float(importance[i]), "rank": rank})
    return pd.DataFrame(rows, columns=["project_id", "gene_id", "importance", "rank"])
