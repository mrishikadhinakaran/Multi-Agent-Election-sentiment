#!/usr/bin/env python3
"""Evaluate sentiment model accuracy and plot results.

By default, evaluates the same sentiment model used by this project
(`distilbert-base-uncased-finetuned-sst-2-english`) on the SST-2 validation set.

Outputs `accuracy_plot.png` next to this script:
  - confusion matrix (row-normalized + counts)
  - bar chart: Accuracy, Macro Precision/Recall/F1
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

try:
    import numpy as np
except ImportError as e:  # pragma: no cover
    raise SystemExit("Install numpy: pip install numpy") from e

try:
    import matplotlib.pyplot as plt
except ImportError as e:  # pragma: no cover
    raise SystemExit("Install matplotlib: pip install matplotlib") from e

try:
    from datasets import load_dataset
except ImportError as e:  # pragma: no cover
    raise SystemExit("Install datasets: pip install datasets") from e

try:
    from sklearn.metrics import (
        accuracy_score,
        confusion_matrix,
        f1_score,
        precision_score,
        recall_score,
    )
except ImportError as e:  # pragma: no cover
    raise SystemExit("Install scikit-learn: pip install scikit-learn") from e

from transformers import pipeline


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument(
        "--model",
        type=str,
        default=os.getenv("SENTIMENT_MODEL", "distilbert-base-uncased-finetuned-sst-2-english"),
        help="HF model id or local checkpoint path.",
    )
    p.add_argument("--split", type=str, default="validation", help="Dataset split to evaluate (default: validation).")
    p.add_argument("--limit", type=int, default=2000, help="Max examples to evaluate (keeps runtime reasonable).")
    p.add_argument("--batch-size", type=int, default=32, help="Inference batch size.")
    p.add_argument(
        "--output",
        type=Path,
        default=Path(__file__).resolve().parent / "accuracy_plot.png",
        help="Output PNG path.",
    )
    return p.parse_args()


def _label_to_int(hf_label: str) -> int:
    lab = str(hf_label).upper()
    if "NEG" in lab:
        return 0
    if "POS" in lab:
        return 1
    raise ValueError(f"Unexpected label: {hf_label!r}")


def main() -> None:
    args = parse_args()

    ds = load_dataset("glue", "sst2", split=args.split)
    if args.limit and args.limit > 0:
        ds = ds.select(range(min(args.limit, len(ds))))

    pipe = pipeline("sentiment-analysis", model=args.model)

    texts = [str(x["sentence"])[:512] for x in ds]
    y_true = [int(x["label"]) for x in ds]  # SST-2: 0=neg, 1=pos

    preds = pipe(texts, batch_size=args.batch_size)
    y_pred = [_label_to_int(p["label"]) for p in preds]

    labels = [0, 1]
    label_names = ["NEG", "POS"]

    cm = confusion_matrix(y_true, y_pred, labels=labels)
    cm_norm = cm.astype(float) / np.maximum(1.0, cm.sum(axis=1, keepdims=True).astype(float))

    acc = float(accuracy_score(y_true, y_pred))
    prec = float(precision_score(y_true, y_pred, average="macro", zero_division=0))
    rec = float(recall_score(y_true, y_pred, average="macro", zero_division=0))
    f1 = float(f1_score(y_true, y_pred, average="macro", zero_division=0))

    fig = plt.figure(figsize=(10.5, 5.2))
    gs = fig.add_gridspec(1, 2, width_ratios=[1.15, 1.0])

    ax0 = fig.add_subplot(gs[0, 0])
    im = ax0.imshow(cm_norm, cmap="Blues", vmin=0.0, vmax=1.0)
    ax0.set_title("Confusion matrix (row-normalized)")
    ax0.set_xlabel("Predicted")
    ax0.set_ylabel("True")
    ax0.set_xticks(range(len(label_names)), label_names)
    ax0.set_yticks(range(len(label_names)), label_names)
    cbar = fig.colorbar(im, ax=ax0, fraction=0.046, pad=0.04)
    cbar.set_label("Fraction of true class", rotation=90)

    # annotate with counts + %
    for i in range(cm.shape[0]):
        for j in range(cm.shape[1]):
            frac = cm_norm[i, j]
            cnt = cm[i, j]
            ax0.text(
                j,
                i,
                f"{cnt}\n{frac:.0%}",
                ha="center",
                va="center",
                fontsize=9,
                color="white" if frac > 0.5 else "black",
            )

    ax1 = fig.add_subplot(gs[0, 1])
    metrics = [("Accuracy", acc), ("Macro Precision", prec), ("Macro Recall", rec), ("Macro F1", f1)]
    names = [m[0] for m in metrics]
    vals = [m[1] for m in metrics]
    colors = ["#355c9a", "#3b82a0", "#2f766f", "#7e57c2"]
    bars = ax1.barh(names, vals, color=colors)
    ax1.set_xlim(0.0, 1.0)
    ax1.set_title("Sentiment model metrics (SST-2)")
    ax1.grid(axis="x", alpha=0.25)
    ax1.invert_yaxis()
    for b, v in zip(bars, vals):
        ax1.text(min(0.98, v + 0.02), b.get_y() + b.get_height() / 2, f"{v:.2f}", va="center", fontsize=9)

    fig.suptitle(f"DistilBERT sentiment accuracy — {args.split} (n={len(ds)})", y=1.02, fontsize=14)
    fig.tight_layout()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(args.output, dpi=150, bbox_inches="tight")
    print(f"Wrote {args.output.resolve()}")


if __name__ == "__main__":
    main()

