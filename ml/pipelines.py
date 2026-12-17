"""Model pipelines: selector -> scaling -> classifier, one object fitted per fold (BR-15, BR-19).

  variance  top-k variance on the raw log-expression (after scaling every gene has variance 1)
  anova     SelectKBest(f_classif): one-way ANOVA F per gene (scale invariant)
  l1        L1-penalised multinomial logistic regression on standardised genes, keeping the k genes
            with the largest coefficients (embedded method); ~16 min per fold on 5,000 genes (Task 13)
  anova_l1  ANOVA prefilter (`prefilter` genes, default 1,000) then the L1 selector among them: the
            embedded method at a cost the full tier can afford; both stages stay inside the fold
  logreg    L2 logistic regression, class_weight="balanced" (BR-16: 35 to 1,095 samples per class)
  rf        random forest, class_weight="balanced_subsample"
"""
from typing import Literal

import numpy as np
from sklearn.ensemble import RandomForestClassifier
from sklearn.feature_selection import SelectFromModel, SelectKBest, f_classif
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from ml.selection import TopKVariance

L1_C = 0.05          # strength of the L1 selector: small C = sparse; k caps the number kept anyway
RF_TREES = 300
N_JOBS = 4


def _l1(k: int, seed: int) -> SelectFromModel:
    l1 = LogisticRegression(penalty="l1", solver="saga", C=L1_C, max_iter=500, tol=1e-3, random_state=seed)
    return SelectFromModel(l1, max_features=k, threshold=-np.inf)


def _selector(selector: str, k: int, seed: int, prefilter: int = 1000):
    if selector == "variance":
        return TopKVariance(k=k)
    if selector == "anova":
        return SelectKBest(f_classif, k=k)
    if selector == "l1":
        return Pipeline([("scale", StandardScaler()), ("l1", _l1(k, seed))])
    if selector == "anova_l1":
        return Pipeline([("prefilter", SelectKBest(f_classif, k=prefilter)), ("scale", StandardScaler()),
                         ("l1", _l1(k, seed))])
    raise ValueError(f"unknown selector {selector!r} (variance, anova, l1, anova_l1)")


def _model(model: str, seed: int):
    if model == "logreg":
        return LogisticRegression(C=1.0, max_iter=2000, class_weight="balanced", random_state=seed)
    if model == "rf":
        return RandomForestClassifier(n_estimators=RF_TREES, class_weight="balanced_subsample", n_jobs=N_JOBS,
                                      random_state=seed)
    raise ValueError(f"unknown model {model!r} (logreg, rf)")


def make_pipeline(selector: Literal["variance", "anova", "l1", "anova_l1"], k: int, model: Literal["logreg", "rf"],
                  seed: int, prefilter: int = 1000) -> Pipeline:
    return Pipeline([("select", _selector(selector, k, seed, prefilter)), ("scale", StandardScaler()),
                     ("model", _model(model, seed))])
