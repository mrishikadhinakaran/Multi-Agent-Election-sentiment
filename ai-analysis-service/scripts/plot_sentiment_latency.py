#!/usr/bin/env python3
"""Benchmark and plot sentiment model latency vs batch size.

Writes `latency_plot.png` next to this script.

This benchmarks the same HuggingFace pipeline used by `SentimentAnalyzer`
(`distilbert-base-uncased-finetuned-sst-2-english` by default).
"""

from __future__ import annotations

import argparse
import os
import time
from pathlib import Path

import torch
from transformers import pipeline

try:
    import matplotlib.pyplot as plt
except ImportError as e:  # pragma: no cover
    raise SystemExit("Install matplotlib: pip install matplotlib") from e


_SAMPLE = (
    "Voters reacted positively to the town hall format and detailed answers on healthcare. "
    "Critics noted gaps on foreign policy and fundraising transparency."
)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--model",
        type=str,
        default=os.getenv("SENTIMENT_MODEL", "distilbert-base-uncased-finetuned-sst-2-english"),
        help="HF id or local path to a checkpoint.",
    )
    p.add_argument(
        "--batch-sizes",
        type=str,
        default=os.getenv("SENTIMENT_LATENCY_BATCH_SIZES", "1,2,4,8,16,32"),
        help="Comma-separated batch sizes.",
    )
    p.add_argument(
        "--trials",
        type=int,
        default=int(os.getenv("SENTIMENT_LATENCY_TRIALS", "25")),
        help="Timed trials per batch size (median reported).",
    )
    p.add_argument(
        "--warmup",
        type=int,
        default=int(os.getenv("SENTIMENT_LATENCY_WARMUP", "5")),
        help="Warmup runs per batch size.",
    )
    p.add_argument(
        "--max-len",
        type=int,
        default=int(os.getenv("SENTIMENT_LATENCY_MAX_LEN", "512")),
        help="Truncate input texts (matches service behavior).",
    )
    p.add_argument(
        "--output",
        type=Path,
        default=Path(__file__).resolve().parent / "latency_plot.png",
        help="Output PNG path.",
    )
    return p.parse_args()


def _median(xs: list[float]) -> float:
    s = sorted(xs)
    n = len(s)
    mid = n // 2
    return (s[mid - 1] + s[mid]) / 2 if n % 2 == 0 else s[mid]


def main() -> None:
    args = parse_args()
    batch_sizes = [int(x.strip()) for x in args.batch_sizes.split(",") if x.strip()]
    if not batch_sizes:
        raise SystemExit("No batch sizes provided")

    device = 0 if torch.cuda.is_available() else -1
    pipe = pipeline("sentiment-analysis", model=args.model, device=device)

    base_text = _SAMPLE[: args.max_len]

    batch_latency_ms: list[float] = []
    per_sample_ms: list[float] = []

    for bs in batch_sizes:
        texts = [base_text] * bs

        for _ in range(args.warmup):
            pipe(texts, batch_size=bs)

        times: list[float] = []
        for _ in range(args.trials):
            t0 = time.perf_counter()
            pipe(texts, batch_size=bs)
            times.append((time.perf_counter() - t0) * 1000.0)

        med = _median(times)
        batch_latency_ms.append(med)
        per_sample_ms.append(med / bs)

    fig, ax = plt.subplots(figsize=(7.5, 4.8))
    ax.plot(batch_sizes, batch_latency_ms, marker="o", linewidth=2, label="sentiment model batch latency")
    ax.plot(batch_sizes, per_sample_ms, marker="s", linestyle="--", linewidth=2, label="sentiment model per-sample latency")

    ax.set_title("Sentiment inference latency vs batch size")
    ax.set_xlabel("Batch size")
    ax.set_ylabel("Latency (ms)")
    ax.grid(True, alpha=0.35)
    ax.legend(loc="upper left")
    fig.tight_layout()

    args.output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(args.output, dpi=150)
    print(f"Wrote {args.output.resolve()}")


if __name__ == "__main__":
    main()

