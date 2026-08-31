from __future__ import annotations

import json
from pathlib import Path
from typing import Sequence

import numpy as np
from numpy.typing import NDArray

from .core import assign_labels


FloatArray = NDArray[np.floating]


def write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")


def save_cluster_plot(
    path: Path,
    shards: Sequence[FloatArray],
    centroids: FloatArray,
    *,
    title: str,
    sample_limit: int = 20_000,
    seed: int = 7400,
) -> bool:
    if centroids.shape[1] != 2:
        return False

    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    points = np.concatenate(shards, axis=0)
    if points.shape[0] > sample_limit:
        rng = np.random.default_rng(seed)
        indexes = rng.choice(points.shape[0], size=sample_limit, replace=False)
        points = points[indexes]
    labels = assign_labels(points, centroids)

    path.parent.mkdir(parents=True, exist_ok=True)
    fig, axis = plt.subplots(figsize=(9.6, 5.4), dpi=160)
    axis.scatter(
        points[:, 0],
        points[:, 1],
        c=labels,
        cmap="tab10",
        s=5,
        alpha=0.34,
        linewidths=0,
    )
    axis.scatter(
        centroids[:, 0],
        centroids[:, 1],
        marker="X",
        c="#101828",
        edgecolors="white",
        linewidths=1.4,
        s=190,
        label="Final centroids",
    )
    axis.set_title(title, loc="left", fontsize=17, fontweight="bold")
    axis.set_xlabel("Feature 1")
    axis.set_ylabel("Feature 2")
    axis.grid(alpha=0.14)
    axis.legend(loc="upper right", frameon=False)
    fig.tight_layout()
    fig.savefig(path, bbox_inches="tight")
    plt.close(fig)
    return True


def save_benchmark_plot(path: Path, records: Sequence[dict[str, object]]) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    sizes = [int(record["points"]) for record in records]
    sequential = [float(record["sequential_median_seconds"]) for record in records]
    distributed = [float(record["ray_median_seconds"]) for record in records]

    path.parent.mkdir(parents=True, exist_ok=True)
    fig, axis = plt.subplots(figsize=(9.6, 5.4), dpi=160)
    axis.plot(sizes, sequential, "o-", linewidth=2.2, label="Sequential NumPy")
    axis.plot(sizes, distributed, "o-", linewidth=2.2, label="Ray cluster")
    axis.set_xscale("log")
    axis.set_xlabel("Number of data points")
    axis.set_ylabel("Median runtime (seconds)")
    axis.set_title("Sequential and Ray k-means runtime", loc="left", fontweight="bold")
    axis.grid(alpha=0.2)
    axis.legend(frameon=False)
    fig.tight_layout()
    fig.savefig(path, bbox_inches="tight")
    plt.close(fig)
