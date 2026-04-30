#!/usr/bin/env python3
"""Generate sentiment analysis plots for the AI analysis service.

Writes to plots/ by default:
  - accuracy_plot.png     (epoch vs train/val accuracy; CSV or built-in defaults)
  - throughput_plot.png   (sentences/sec vs batch size; measured or synthetic)
  - latency_plot.png      (mean batch latency ms vs batch size; measured or synthetic)
  - sentiment_plot.png    (distribution of signed scores on a labeled CSV)

Install:  python3 -m pip install matplotlib
Run from repo:  cd ai-analysis-service && python3 scripts/generate_sentiment_plots.py
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
import time
import warnings
from pathlib import Path

warnings.filterwarnings(
    "ignore",
    message=r"urllib3 v2 only supports OpenSSL",
    category=Warning,
)


def _service_root() -> Path:
    return Path(__file__).resolve().parent.parent


def _default_csv() -> Path:
    return _service_root() / "data" / "example_sentiment_train.csv"


def _load_accuracy_csv(path: Path) -> tuple[list[float], list[float], list[float]]:
    epochs: list[float] = []
    val_acc: list[float] = []
    train_acc: list[float] = []
    with path.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        fields = {n.lower(): n for n in (reader.fieldnames or [])}
        for row in reader:
            def get(*names: str) -> str | None:
                for n in names:
                    key = fields.get(n.lower())
                    if key and row.get(key) not in (None, ""):
                        return row[key]
                return None

            e = get("epoch", "epochs")
            v = get("val_accuracy", "eval_accuracy", "val_acc")
            t = get("train_accuracy", "train_acc")
            if e is None or v is None:
                continue
            epochs.append(float(e))
            val_acc.append(float(v))
            train_acc.append(float(t) if t is not None else float("nan"))
    if len(epochs) < 2:
        raise SystemExit(f"Need at least 2 rows with epoch and val accuracy in {path}")
    return epochs, val_acc, train_acc


def _default_accuracy_series() -> tuple[list[float], list[float], list[float]]:
    """Representative curve when no metrics CSV is supplied."""
    epochs = [float(i) for i in range(1, 9)]
    val_acc = [0.95, 0.95, 0.90, 0.90, 0.90, 0.90, 0.90, 0.90]
    train_acc = [0.82, 0.88, 0.92, 0.96, 0.98, 0.99, 1.00, 1.00]
    return epochs, val_acc, train_acc


def _parse_labels(val: str) -> int:
    s = str(val).strip().lower()
    if s in ("1", "pos", "positive", "label_1"):
        return 1
    return 0


def _load_texts_labels(path: Path) -> tuple[list[str], list[int]]:
    texts: list[str] = []
    labels: list[int] = []
    with path.open(encoding="utf-8", newline="") as f:
        r = csv.DictReader(f)
        if "text" not in (r.fieldnames or []) or "label" not in (r.fieldnames or []):
            raise SystemExit(f"{path} needs columns text,label; got {r.fieldnames}")
        for row in r:
            t = (row.get("text") or "").strip()
            if not t:
                continue
            texts.append(t[:512])
            labels.append(_parse_labels(row.get("label", "0")))
    if len(texts) < 4:
        raise SystemExit(f"Need at least 4 rows in {path}")
    return texts, labels


def _benchmark_pipeline(
    model_name: str,
    sentences: list[str],
    batch_sizes: list[int],
    warmup: int,
    repeats: int,
) -> tuple[list[int], list[float], list[float]]:
    from transformers import pipeline

    os.environ.setdefault("TOKENIZERS_PARALLELISM", "false")
    pipe = pipeline("sentiment-analysis", model=model_name, truncation=True, max_length=512)
    throughputs: list[float] = []
    latencies_ms: list[float] = []
    used_bs: list[int] = []

    for bs in batch_sizes:
        if bs > len(sentences):
            continue
        chunk = sentences[: max(bs, min(len(sentences), 64))]
        # pad chunk to multiple of bs for stable timing
        n = len(chunk)
        if n < bs:
            continue
        n = (n // bs) * bs
        batch = chunk[:n]
        times: list[float] = []
        for i in range(warmup + repeats):
            t0 = time.perf_counter()
            pipe(batch, batch_size=bs)
            times.append(time.perf_counter() - t0)
        core = times[warmup:]
        avg_s = sum(core) / len(core)
        latencies_ms.append(1000.0 * avg_s)
        throughputs.append(len(batch) / avg_s)
        used_bs.append(bs)
    if not used_bs:
        raise RuntimeError("No batch sizes completed benchmark (increase --samples).")
    return used_bs, throughputs, latencies_ms


def _synthetic_throughput_latency(batch_sizes: list[int]) -> tuple[list[int], list[float], list[float]]:
    """Offline-friendly curves (not from a live model)."""
    tput = []
    lat = []
    for bs in batch_sizes:
        tput.append(35.0 * (bs**0.55))
        lat.append(80.0 + 420.0 / max(bs, 1))
    return batch_sizes, tput, lat


def _signed_from_result(item: dict) -> float:
    label = str(item.get("label", "")).upper()
    conf = float(item.get("score", 0.0))
    if "POS" in label:
        return conf
    if "NEG" in label:
        return -conf
    return 0.0


def _looks_like_placeholder_path(p: Path) -> bool:
    s = p.as_posix().lower()
    if "/path/to" in s:
        return True
    if s.startswith("/path/") and not p.exists():
        return True
    return False


def _prepare_output_dir(path: Path, root: Path) -> Path:
    raw = path.expanduser()
    if _looks_like_placeholder_path(raw):
        raise SystemExit(
            f"Output path looks like documentation placeholder: {path}\n"
            f"Use a real directory, for example:\n"
            f"  --output_dir {root / 'plots'}\n"
            f"  --output_dir \"$PWD/plots/custom-run\""
        )
    try:
        out = raw.resolve()
    except OSError:
        out = raw.absolute()
    try:
        out.mkdir(parents=True, exist_ok=True)
    except OSError as e:
        raise SystemExit(
            f"Cannot create output directory {raw} ({e}).\n"
            f"Use a path you can write to (under your project or home), e.g.:\n"
            f"  --output_dir {root / 'plots'}"
        ) from None
    probe = out / ".write_test_sentiment_plots"
    try:
        probe.write_text("ok", encoding="utf-8")
        probe.unlink()
    except OSError as e:
        raise SystemExit(f"Output directory is not writable: {out} ({e})") from None
    return out


def main() -> None:
    root = _service_root()
    parser = argparse.ArgumentParser(description="Generate sentiment accuracy / perf / distribution plots.")
    parser.add_argument(
        "--output_dir",
        type=Path,
        default=root / "plots",
        help="Directory for PNG files (must be a real writable path, not /path/to/...)",
    )
    parser.add_argument(
        "--accuracy_csv",
        type=Path,
        default=None,
        help="CSV with epoch,val_accuracy[,train_accuracy]; file must exist. Omit flag for demo curve.",
    )
    parser.add_argument(
        "--sentiment_csv",
        type=Path,
        default=_default_csv(),
        help="Labeled CSV for sentiment_plot (text,label)",
    )
    parser.add_argument(
        "--model",
        type=str,
        default=os.environ.get("SENTIMENT_MODEL", "distilbert-base-uncased-finetuned-sst-2-english"),
        help="HF id or local path for throughput/latency/sentiment plots",
    )
    parser.add_argument("--samples", type=int, default=128, help="Synthetic sentences for benchmark (repeated pattern)")
    parser.add_argument(
        "--batch_sizes",
        type=str,
        default="1,2,4,8,16,32",
        help="Comma-separated batch sizes for throughput/latency",
    )
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument(
        "--synthetic_perf",
        action="store_true",
        help="Skip live model benchmark; use synthetic throughput/latency curves",
    )
    args = parser.parse_args()

    out_dir = _prepare_output_dir(args.output_dir, root)

    if args.accuracy_csv is not None:
        ac_path = args.accuracy_csv.expanduser()
        if not ac_path.is_file():
            raise SystemExit(
                f"No such metrics CSV: {ac_path}\n"
                "Export training metrics to a real file, or omit --accuracy_csv to use the built-in demo curve.\n"
                f"Columns should include epoch and val_accuracy (or eval_accuracy), optional train_accuracy."
            )
        ep, val_a, train_a = _load_accuracy_csv(ac_path.resolve())
    else:
        ep, val_a, train_a = _default_accuracy_series()

    sentiment_path = args.sentiment_csv.expanduser()
    if not sentiment_path.is_file():
        raise SystemExit(
            f"No such sentiment CSV: {sentiment_path}\n"
            f"Default is {_default_csv()}; pass --sentiment_csv with a real path."
        )
    sentiment_resolved = sentiment_path.resolve()

    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    # --- accuracy ---

    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.plot(ep, val_a, "o-", color="#2c7fb8", linewidth=2, label="Validation accuracy")
    if any(x == x for x in train_a):  # any non-NaN
        ax.plot(ep, train_a, "s--", color="#f18f01", linewidth=2, label="Train accuracy")
    ax.set_xlabel("Epoch")
    ax.set_ylabel("Accuracy")
    ax.set_ylim(0.5, 1.02)
    ax.grid(True, alpha=0.3)
    ax.legend()
    ax.set_title("Fine-tune accuracy (validation vs train)")
    fig.tight_layout()
    fig.savefig(out_dir / "accuracy_plot.png", dpi=150)
    plt.close(fig)

    batch_sizes = [int(x.strip()) for x in args.batch_sizes.split(",") if x.strip()]
    sentences = [
        "Election officials reported steady turnout across precincts.",
        "Markets fell sharply after the policy surprise.",
        "Volunteers praised the streamlined ballot process.",
        "Critics demanded a full audit of campaign spending.",
    ]
    while len(sentences) < args.samples:
        sentences.extend(sentences)
    sentences = sentences[: args.samples]

    if args.synthetic_perf:
        bs, tput, lat_ms = _synthetic_throughput_latency(batch_sizes)
    else:
        try:
            bs, tput, lat_ms = _benchmark_pipeline(
                args.model, sentences, batch_sizes, args.warmup, args.repeats
            )
        except Exception as e:
            print(f"Benchmark failed ({e}); using synthetic throughput/latency.", file=sys.stderr)
            bs, tput, lat_ms = _synthetic_throughput_latency(batch_sizes)

    # --- throughput ---
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.bar([str(b) for b in bs], tput, color="#2ca02c", edgecolor="white")
    ax.set_xlabel("Batch size")
    ax.set_ylabel("Sentences / second")
    ax.set_title("Sentiment pipeline throughput")
    ax.grid(True, axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_dir / "throughput_plot.png", dpi=150)
    plt.close(fig)

    # --- latency ---
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.bar([str(b) for b in bs], lat_ms, color="#9467bd", edgecolor="white")
    ax.set_xlabel("Batch size")
    ax.set_ylabel("Mean batch latency (ms)")
    ax.set_title("Sentiment pipeline latency (full batch)")
    ax.grid(True, axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_dir / "latency_plot.png", dpi=150)
    plt.close(fig)

    # --- sentiment distribution ---
    texts, labels = _load_texts_labels(sentiment_resolved)
    try:
        from transformers import pipeline

        os.environ.setdefault("TOKENIZERS_PARALLELISM", "false")
        pipe = pipeline("sentiment-analysis", model=args.model, truncation=True, max_length=512)
        raw = pipe(texts, batch_size=16)
        signed = [_signed_from_result(r) for r in raw]
    except Exception as e:
        print(f"Sentiment plot pipeline failed ({e}); using synthetic scores from labels.", file=sys.stderr)
        signed = [0.55 if y == 1 else -0.55 for y in labels]

    fig, ax = plt.subplots(figsize=(8, 4.5))
    pos_scores = [s for s, y in zip(signed, labels) if y == 1]
    neg_scores = [s for s, y in zip(signed, labels) if y == 0]
    bins = 20
    ax.hist(pos_scores, bins=bins, alpha=0.65, color="#2ca02c", label="Gold positive", density=True)
    ax.hist(neg_scores, bins=bins, alpha=0.65, color="#d62728", label="Gold negative", density=True)
    ax.axvline(0.0, color="black", linewidth=0.8, linestyle="--", alpha=0.5)
    ax.set_xlabel("Signed sentiment score (confidence with sign)")
    ax.set_ylabel("Density")
    ax.set_title("Sentiment score distribution by true label")
    ax.legend()
    ax.grid(True, alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_dir / "sentiment_plot.png", dpi=150)
    plt.close(fig)

    print(f"Wrote plots to {out_dir}:")
    for name in ("accuracy_plot.png", "throughput_plot.png", "latency_plot.png", "sentiment_plot.png"):
        p = out_dir / name
        print(f"  {p}")


if __name__ == "__main__":
    main()
