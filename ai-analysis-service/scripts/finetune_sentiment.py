#!/usr/bin/env python3
"""Fine-tune a binary sentiment model compatible with processors.SentimentAnalyzer.

The analyzer maps pipeline labels by substring: "POS" -> positive signed score,
"NEG" -> negative. Use id2label {0: "NEGATIVE", 1: "POSITIVE"} (default for SST-2).

Defaults favor generalization (stratified val split, weight decay, label smoothing,
dropout, early stopping). Perfect validation accuracy on small data is not a goal;
use more labeled data and a dedicated test set for trustworthy accuracy.

Train file: CSV or JSONL with a text column and a label column. Labels may be:
  integers 0/1 (0=negative, 1=positive), or strings like negative/positive/neg/pos.

Example (macOS / many Linux installs only have python3 on PATH):
  python3 -m pip install -r requirements-train.txt
  # Quick smoke run using bundled rows (replace with your CSV path for real training):
  python3 scripts/finetune_sentiment.py --demo --output_dir models/demo-sentiment
  python3 scripts/finetune_sentiment.py \\
    --train_file data/your_labels.csv \\
    --output_dir models/election-sentiment-distilbert

Then point the processor at the saved model directory (the inner "model" folder):
  export SENTIMENT_MODEL=/absolute/path/to/models/election-sentiment-distilbert/model
"""

from __future__ import annotations

import argparse
import inspect
import json
import os
import sys
import warnings
from pathlib import Path

# Must run before any import of urllib3 (e.g. via transformers/datasets), or the
# LibreSSL/OpenSSL notice fires during urllib3's __init__ before filters apply.
warnings.filterwarnings(
    "ignore",
    message=r"urllib3 v2 only supports OpenSSL",
    category=Warning,
)

import numpy as np


def _bundled_example_train_path() -> Path:
    return Path(__file__).resolve().parent.parent / "data" / "example_sentiment_train.csv"


def _normalize_label(raw: object) -> int | None:
    if raw is None or (isinstance(raw, float) and np.isnan(raw)):
        return None
    if isinstance(raw, (bool, np.bool_)):
        return int(raw)
    if isinstance(raw, (int, np.integer)):
        v = int(raw)
        if v in (0, 1):
            return v
        if v == -1:
            return 0
        return None
    s = str(raw).strip().lower()
    if s in ("0", "neg", "negative", "label_0"):
        return 0
    if s in ("1", "pos", "positive", "label_1"):
        return 1
    return None


def _load_rows(path: Path, text_key: str, label_key: str) -> tuple[list[str], list[int]]:
    suffix = path.suffix.lower()
    texts: list[str] = []
    labels: list[int] = []
    if suffix == ".jsonl":
        with path.open(encoding="utf-8") as f:
            for line_no, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue
                row = json.loads(line)
                t, lbl = row.get(text_key), row.get(label_key)
                n = _normalize_label(lbl)
                if t is None or n is None:
                    print(f"skip jsonl line {line_no}: missing or bad label", file=sys.stderr)
                    continue
                texts.append(str(t))
                labels.append(n)
    elif suffix == ".csv":
        import csv

        with path.open(encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            if text_key not in (reader.fieldnames or []) or label_key not in (reader.fieldnames or []):
                raise SystemExit(f"CSV must have columns {text_key!r} and {label_key!r}; got {reader.fieldnames}")
            for line_no, row in enumerate(reader, 2):
                n = _normalize_label(row.get(label_key))
                t = row.get(text_key)
                if t is None or not str(t).strip() or n is None:
                    print(f"skip csv row {line_no}: missing or bad label", file=sys.stderr)
                    continue
                texts.append(str(t).strip())
                labels.append(n)
    else:
        raise SystemExit(f"Unsupported train file type {suffix!r}; use .csv or .jsonl")
    if len(texts) < 10:
        raise SystemExit(f"Need at least 10 labeled rows; got {len(texts)}")
    return texts, labels


def _stratified_train_test_split(full, test_size: float, seed: int) -> dict:
    """Stratify by label when each class has enough rows for HF datasets."""
    from collections import Counter

    labels = full["label"]
    counts = Counter(labels)
    n = len(labels)
    val_n = max(1, int(round(n * test_size)))
    # Stratify needs at least 2 per class in train and val after split (heuristic).
    stratify_ok = min(counts.values()) >= 2 and val_n >= 2 and (n - val_n) >= 2
    if stratify_ok:
        try:
            return full.train_test_split(test_size=test_size, seed=seed, stratify_by_column="label")
        except Exception:
            pass
    return full.train_test_split(test_size=test_size, seed=seed)


def main() -> None:
    parser = argparse.ArgumentParser(description="Fine-tune binary sentiment for SentimentAnalyzer.")
    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--train_file", type=Path, help="CSV or JSONL path (columns: text, label by default)")
    src.add_argument(
        "--demo",
        action="store_true",
        help=f"Use bundled example data ({_bundled_example_train_path().name}) for a smoke run",
    )
    parser.add_argument("--validation_file", type=Path, default=None, help="Optional CSV/JSONL for eval")
    parser.add_argument("--text_column", type=str, default="text")
    parser.add_argument("--label_column", type=str, default="label")
    parser.add_argument(
        "--model_name",
        type=str,
        default="distilbert-base-uncased-finetuned-sst-2-english",
        help="HF model id or local path to continue fine-tuning",
    )
    parser.add_argument("--output_dir", type=Path, required=True)
    parser.add_argument("--num_epochs", type=float, default=8.0, help="Max epochs; early stopping may finish sooner")
    parser.add_argument("--batch_size", type=int, default=16)
    parser.add_argument("--learning_rate", type=float, default=1.5e-5)
    parser.add_argument("--max_length", type=int, default=512)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--validation_fraction",
        type=float,
        default=0.28,
        help="If no --validation_file, hold out this fraction (stratified by label when possible)",
    )
    parser.add_argument("--weight_decay", type=float, default=0.06, help="L2 regularization on AdamW weights")
    parser.add_argument(
        "--label_smoothing",
        type=float,
        default=0.1,
        help="Softens targets to reduce overfitting (0 disables if your transformers build supports it)",
    )
    parser.add_argument(
        "--dropout",
        type=float,
        default=0.24,
        help="Classifier + hidden dropout override (DistilBERT attention_dropout matched when present)",
    )
    parser.add_argument(
        "--early_stopping_patience",
        type=int,
        default=2,
        help="Stop if eval_loss does not improve for this many eval rounds; 0 disables",
    )
    args = parser.parse_args()

    if args.demo:
        args.train_file = _bundled_example_train_path()

    train_path = args.train_file.expanduser()
    if not train_path.is_file():
        example = _bundled_example_train_path().resolve()
        raise SystemExit(
            f"No such train file: {train_path}\n\n"
            "That path must exist. Create a CSV with columns 'text' and 'label' (0=negative, 1=positive), "
            "or point --train_file at an existing file.\n\n"
            f"Bundled example you can train on immediately:\n"
            f"  --train_file {example}\n\n"
            "Or smoke-test without your own file:\n"
            "  python3 scripts/finetune_sentiment.py --demo --output_dir models/demo-sentiment"
        )

    os.environ.setdefault("TOKENIZERS_PARALLELISM", "false")

    from datasets import Dataset
    from transformers import (
        AutoModelForSequenceClassification,
        AutoTokenizer,
        DataCollatorWithPadding,
        EarlyStoppingCallback,
        Trainer,
        TrainingArguments,
    )

    train_texts, train_labels = _load_rows(train_path, args.text_column, args.label_column)
    if args.validation_file:
        val_texts, val_labels = _load_rows(args.validation_file, args.text_column, args.label_column)
        train_ds = Dataset.from_dict({"text": train_texts, "label": train_labels})
        val_ds = Dataset.from_dict({"text": val_texts, "label": val_labels})
    else:
        full = Dataset.from_dict({"text": train_texts, "label": train_labels})
        split = _stratified_train_test_split(full, args.validation_fraction, args.seed)
        train_ds, val_ds = split["train"], split["test"]

    tokenizer = AutoTokenizer.from_pretrained(args.model_name)
    model = AutoModelForSequenceClassification.from_pretrained(
        args.model_name,
        num_labels=2,
        id2label={0: "NEGATIVE", 1: "POSITIVE"},
        label2id={"NEGATIVE": 0, "POSITIVE": 1},
    )
    if args.dropout is not None and args.dropout >= 0:
        model.config.dropout = float(args.dropout)
        if hasattr(model.config, "attention_dropout"):
            model.config.attention_dropout = float(args.dropout)

    def tokenize(batch: dict) -> dict:
        return tokenizer(
            batch["text"],
            truncation=True,
            max_length=args.max_length,
        )

    train_tok = train_ds.map(tokenize, batched=True, remove_columns=["text"])
    val_tok = val_ds.map(tokenize, batched=True, remove_columns=["text"])
    train_tok = train_tok.rename_column("label", "labels")
    val_tok = val_tok.rename_column("label", "labels")

    out = args.output_dir
    out.mkdir(parents=True, exist_ok=True)

    ta_sig = inspect.signature(TrainingArguments.__init__).parameters
    training_kw: dict = dict(
        output_dir=str(out / "trainer_checkpoints"),
        learning_rate=args.learning_rate,
        per_device_train_batch_size=args.batch_size,
        per_device_eval_batch_size=args.batch_size,
        num_train_epochs=args.num_epochs,
        eval_strategy="epoch",
        save_strategy="epoch",
        save_total_limit=2,
        load_best_model_at_end=True,
        metric_for_best_model="eval_loss",
        greater_is_better=False,
        weight_decay=args.weight_decay,
        seed=args.seed,
        report_to="none",
        dataloader_pin_memory=False,
    )
    if args.label_smoothing > 0 and "label_smoothing_factor" in ta_sig:
        training_kw["label_smoothing_factor"] = args.label_smoothing
    training_args = TrainingArguments(**training_kw)

    def compute_metrics(eval_pred):
        logits, labels = eval_pred
        preds = np.argmax(logits, axis=-1)
        return {"accuracy": float((preds == labels).mean())}

    callbacks = []
    if args.early_stopping_patience > 0:
        callbacks.append(EarlyStoppingCallback(early_stopping_patience=args.early_stopping_patience))

    trainer_kw: dict = dict(
        model=model,
        args=training_args,
        train_dataset=train_tok,
        eval_dataset=val_tok,
        data_collator=DataCollatorWithPadding(tokenizer),
        compute_metrics=compute_metrics,
        callbacks=callbacks,
    )
    if "processing_class" in inspect.signature(Trainer.__init__).parameters:
        trainer_kw["processing_class"] = tokenizer
    else:
        trainer_kw["tokenizer"] = tokenizer
    trainer = Trainer(**trainer_kw)
    trainer.train()
    val_metrics = trainer.evaluate(eval_dataset=val_tok)
    train_fit = trainer.evaluate(eval_dataset=train_tok)
    val_acc = float(val_metrics.get("eval_accuracy", float("nan")))
    train_acc = float(train_fit.get("eval_accuracy", float("nan")))
    gap = train_acc - val_acc
    print(
        f"Validation accuracy: {val_acc:.4f}  |  train-set accuracy: {train_acc:.4f}  |  gap: {gap:+.4f} "
        "(large gap suggests overfitting; aim for strong val accuracy on enough held-out data.)"
    )
    save_dir = out / "model"
    trainer.save_model(str(save_dir))
    tokenizer.save_pretrained(str(save_dir))
    print(f"Saved model to {save_dir.resolve()}")
    print("Set SENTIMENT_MODEL to that directory (or upload to Hub and use the repo id).")


if __name__ == "__main__":
    main()
