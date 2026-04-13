#!/usr/bin/env python3
"""Plot sentiment inference throughput vs batch size (post fine-tune). Saves throughput_plot.png.

  pip install matplotlib
  PYTHONPATH=../src python plot_inference_throughput.py --model path/to/final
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

# Short neutral snippets; repeated to stabilize timing (same length as typical sentence cap).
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
        help="HF id or local path to fine-tuned checkpoint.",
    )
    p.add_argument(
        "--batch-sizes",
        type=str,
        default="4,5,6,7,8",
        help="Comma-separated batch sizes (integers).",
    )
    p.add_argument("--total-samples", type=int, default=512, help="Texts scored per batch-size trial.")
    p.add_argument("--warmup-batches", type=int, default=3)
    p.add_argument("--repeats", type=int, default=2, help="Timed repeats; median throughput reported.")
    p.add_argument("--output", type=Path, default=Path(__file__).resolve().parent / "throughput_plot.png")
    p.add_argument(
        "--label",
        type=str,
        default="fine-tuned (or primary model)",
        help="Legend label for the series.",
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
        raise SystemExit("No batch sizes")

    device = 0 if torch.cuda.is_available() else -1
    pipe = pipeline("sentiment-analysis", model=args.model, device=device)

    texts = [_SAMPLE[:512]] * args.total_samples
    throughputs: list[float] = []

    for bs in batch_sizes:
        for _ in range(args.warmup_batches):
            pipe(texts[: bs * 4], batch_size=bs)

        rates: list[float] = []
        for _ in range(args.repeats):
            t0 = time.perf_counter()
            pipe(texts, batch_size=bs)
            elapsed = time.perf_counter() - t0
            rates.append(len(texts) / elapsed)
        throughputs.append(_median(rates))

    fig, ax = plt.subplots(figsize=(7, 4.5))
    ax.plot(batch_sizes, throughputs, marker="o", linewidth=2, label=args.label)
    ax.set_title("Sentiment inference throughput vs batch size")
    ax.set_xlabel("Batch size")
    ax.set_ylabel("Throughput (samples / second)")
    ax.grid(True, alpha=0.35)
    ax.legend()
    fig.tight_layout()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(args.output, dpi=150)
    print(f"Wrote {args.output.resolve()}")
    for bs, tp in zip(batch_sizes, throughputs):
        print(f"  batch_size={bs}  throughput={tp:.1f} samples/s")


if __name__ == "__main__":
    main()
