"""Feature selection inside the pipeline (BR-15, BR-19): fitted on the train fold only."""
import numpy as np
import pytest

from ml.pipelines import make_pipeline
from ml.selection import fit_on_fold, selected_genes


def _data(seed: int = 0):
    """3 classes; genes 0-4 carry the class signal (ANOVA/L1 should find them), genes 5-9 have a huge
    variance but no signal (the variance filter picks them: it is unsupervised), the rest is noise."""
    rng = np.random.default_rng(seed)
    n, p = 300, 60
    y = np.repeat(["A", "B", "C"], n // 3)
    X = rng.normal(size=(n, p))
    X[:, :5] += np.where(y[:, None] == "A", 3.0, np.where(y[:, None] == "B", -3.0, 0.0))
    X[:, 5:10] *= 20.0
    genes = [f"ENSG{i:011d}" for i in range(p)]
    return X, y, genes


@pytest.mark.parametrize("selector", ["variance", "anova", "l1", "anova_l1"])
@pytest.mark.parametrize("model", ["logreg", "rf"])
def test_pipeline_selects_k_genes_and_predicts(selector, model):
    X, y, genes = _data()
    pipe = make_pipeline(selector, k=5, model=model, seed=0).fit(X, y)
    chosen = selected_genes(pipe, genes)
    assert len(chosen) == 5 and set(chosen) <= set(genes)
    assert set(pipe.predict(X[:10])) <= {"A", "B", "C"}
    signal, high_variance = set(genes[:5]), set(genes[5:10])
    assert set(chosen) == (high_variance if selector == "variance" else signal)


def test_selector_is_a_step_inside_the_pipeline():
    pipe = make_pipeline("anova", k=5, model="logreg", seed=0)
    assert [name for name, _ in pipe.steps][-1] == "model" and "select" in dict(pipe.steps)


def test_selector_fitted_only_on_train_fold():
    """Relabelling the test rows must not change the genes chosen; relabelling train rows must."""
    X, y, genes = _data()
    rng = np.random.default_rng(1)
    test = rng.choice(len(y), size=60, replace=False)
    train = np.setdiff1d(np.arange(len(y)), test)
    _, chosen = fit_on_fold(make_pipeline("anova", 5, "logreg", 0), X, y, train, genes)

    y_test_relabelled = y.copy()
    y_test_relabelled[test] = "C"                                            # every test label wrong
    _, same = fit_on_fold(make_pipeline("anova", 5, "logreg", 0), X, y_test_relabelled, train, genes)
    assert same == chosen

    y_train_shuffled = y.copy()
    y_train_shuffled[train] = rng.permutation(y[train])                    # control: the signal is gone
    _, different = fit_on_fold(make_pipeline("anova", 5, "logreg", 0), X, y_train_shuffled, train, genes)
    assert different != chosen


def test_pipeline_is_deterministic_for_a_seed():
    X, y, genes = _data()
    a = selected_genes(make_pipeline("l1", 5, "rf", seed=3).fit(X, y), genes)
    b = selected_genes(make_pipeline("l1", 5, "rf", seed=3).fit(X, y), genes)
    assert a == b


def test_unknown_selector_or_model_is_rejected():
    with pytest.raises(ValueError):
        make_pipeline("pca", 5, "logreg", 0)
    with pytest.raises(ValueError):
        make_pipeline("anova", 5, "svm", 0)


def test_two_stage_selector_maps_back_to_the_original_genes():
    """anova_l1 = ANOVA prefilter then L1 among those genes: the reported genes must be original
    column names, not positions inside the prefiltered matrix."""
    X, y, genes = _data()
    pipe = make_pipeline("anova_l1", k=5, model="logreg", seed=0, prefilter=20).fit(X, y)
    assert set(selected_genes(pipe, genes)) == set(genes[:5])
