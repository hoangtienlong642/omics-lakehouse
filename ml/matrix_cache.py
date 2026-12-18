"""The modeling matrix as local files, so a long scikit-learn run needs no JVM: a child process
loads it through Spark (`python -m ml.matrix_cache --out DIR`) and exits, the parent reads the files.
(In the Airflow scheduler container, the Spark driver's heap held during the model fits pushed the
container to its memory limit and froze it for 35 minutes, Task 16.)"""
import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd


def save_matrix(X: pd.DataFrame, meta: pd.DataFrame, directory: Path) -> None:
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    np.save(directory / "X.npy", X.to_numpy(dtype=np.float32))
    (directory / "genes.json").write_text(json.dumps(list(X.columns)))
    meta.reset_index(names="sample_id").to_parquet(directory / "meta.parquet", index=False)
    (directory / "attrs.json").write_text(json.dumps({k: int(v) for k, v in meta.attrs.items()}))


def load_matrix(directory: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    directory = Path(directory)
    meta = pd.read_parquet(directory / "meta.parquet").set_index("sample_id")
    meta.index.name = None
    X = pd.DataFrame(np.load(directory / "X.npy"), index=meta.index,
                     columns=json.loads((directory / "genes.json").read_text()))
    meta.attrs = json.loads((directory / "attrs.json").read_text())
    return X, meta


def main() -> None:
    from ml.data_access import get_spark, load_modeling_matrix

    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--out", required=True)
    parser.add_argument("--top-variance", type=int, default=5000)
    args = parser.parse_args()
    spark = get_spark("matrix-cache", principal="svc_ml")
    X, meta = load_modeling_matrix(spark, None, top_variance=args.top_variance)
    spark.stop()
    save_matrix(X, meta, Path(args.out))
    print(f"matrix {X.shape[0]} x {X.shape[1]} cached in {args.out}", flush=True)


if __name__ == "__main__":
    main()
