#!/usr/bin/env python3
"""Plot entity sentiment over time (raw + exponential smoothing).

Data sources (pick one):
  - Live storage API: GET /entity/{id}/history?window=...
  - JSON file: response from that endpoint (`points` array), or `/changes` export (`items` + --entity),
    or repo-root graph_change_examples.json (--examples-bundle).

  PYTHONPATH=../src is not required.

Example:
  python plot_sentiment_timeline.py --base-url http://127.0.0.1:8020 --entity "Biden" --window 14d
  python plot_sentiment_timeline.py --input ../graph_change_examples.json --examples-bundle --entity Alice
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

try:
    import matplotlib.pyplot as plt
    import matplotlib.dates as mdates
except ImportError as e:  # pragma: no cover
    raise SystemExit("Install matplotlib: pip install matplotlib") from e


def _parse_time(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    s = str(value).replace("Z", "+00:00")
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _ewm(series: list[float], alpha: float) -> list[float]:
    if not series:
        return []
    out: list[float] = []
    smooth: float | None = None
    for x in series:
        smooth = alpha * x + (1.0 - alpha) * smooth if smooth is not None else x
        out.append(smooth)
    return out


def _history_from_changes_api(
    base_url: str, entity: str, from_iso: str, to_iso: str
) -> tuple[list[datetime], list[float]]:
    q = urllib.parse.urlencode({"from": from_iso, "to": to_iso, "entity": entity})
    url = f"{base_url.rstrip('/')}/changes?{q}"
    req = urllib.request.Request(url=url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            body = json.loads(resp.read().decode("utf-8"))
    except urllib.error.URLError as e:
        raise SystemExit(f"Failed to fetch {url}: {e}") from e
    items = body.get("items") or []
    rows = _rows_from_changes_items(items, entity)
    if not rows:
        raise SystemExit(f"No graph change rows for entity {entity!r} in the given range")
    return [r["event_time"] for r in rows], [r["sentiment"] for r in rows]


def _history_from_api(base_url: str, entity: str, window: str) -> tuple[list[datetime], list[float]]:
    path = f"/entity/{urllib.parse.quote(entity, safe='')}/history"
    q = urllib.parse.urlencode({"window": window})
    url = f"{base_url.rstrip('/')}{path}?{q}"
    req = urllib.request.Request(url=url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            body = json.loads(resp.read().decode("utf-8"))
    except urllib.error.URLError as e:
        raise SystemExit(f"Failed to fetch {url}: {e}") from e

    points = body.get("points") or []
    times: list[datetime] = []
    scores: list[float] = []
    for p in points:
        times.append(_parse_time(p["time"]))
        scores.append(float(p["sentiment"]))
    return times, scores


def _rows_from_changes_items(items: list[dict], entity: str) -> list[dict]:
    """Normalize /changes `items` rows for entity history extraction."""
    out: list[dict] = []
    for row in items:
        ch = row.get("changes") or {}
        for ec in ch.get("entity_changes", []):
            if ec.get("id") != entity:
                continue
            et = row.get("event_time")
            if et is None:
                continue
            out.append(
                {
                    "event_time": _parse_time(et) if not isinstance(et, datetime) else et,
                    "article_id": row.get("article_id"),
                    "sentiment": float(ec["new_sentiment"]),
                }
            )
    out.sort(key=lambda r: r["event_time"])
    return out


def _load_examples_bundle(path: Path, entity: str) -> tuple[list[datetime], list[float]]:
    data = json.loads(path.read_text(encoding="utf-8"))
    rows: list[tuple[datetime, float, str]] = []
    for _key, payload in data.items():
        if not isinstance(payload, dict):
            continue
        if "timestamp" not in payload or "entity_changes" not in payload:
            continue
        ts = datetime.fromtimestamp(int(payload["timestamp"]) / 1000.0, tz=timezone.utc)
        for ec in payload.get("entity_changes", []):
            if ec.get("id") != entity:
                continue
            rows.append((ts, float(ec["new_sentiment"]), str(payload.get("article_id", ""))))
    rows.sort(key=lambda t: t[0])
    if not rows:
        raise SystemExit(f"No entity_changes for {entity!r} in {path}")
    times = [r[0] for r in rows]
    scores = [r[1] for r in rows]
    return times, scores


def _load_input_file(path: Path, entity: str | None, examples_bundle: bool) -> tuple[list[datetime], list[float]]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    if examples_bundle:
        if entity is None:
            raise SystemExit("--entity is required with --examples-bundle")
        return _load_examples_bundle(path, entity)

    if "points" in raw:
        times, scores = [], []
        for p in raw["points"]:
            times.append(_parse_time(p["time"]))
            scores.append(float(p["sentiment"]))
        return times, scores

    items = raw.get("items")
    if items is not None and entity is not None:
        rows = _rows_from_changes_items(items, entity)
        if not rows:
            raise SystemExit(f"No matching entity {entity!r} in changes items")
        return [r["event_time"] for r in rows], [r["sentiment"] for r in rows]

    raise SystemExit(
        "Unrecognized JSON: use history export ({\"points\": [...]}), "
        "/changes export ({\"items\": [...]} with --entity), or --examples-bundle"
    )


def plot_sentiment(
    times: list[datetime],
    scores: list[float],
    *,
    entity_label: str,
    alpha: float,
    output: Path,
) -> None:
    if len(times) != len(scores) or not times:
        raise SystemExit("No data points to plot")

    smoothed = _ewm(scores, alpha)

    fig, ax = plt.subplots(figsize=(9, 4.8))
    ax.axhline(0.0, color="gray", linewidth=0.8, alpha=0.5)

    raw_kw: dict = {"color": "#d9e2ef", "linewidth": 1.0, "label": "Raw sentiment", "zorder": 1}
    if len(times) <= 8:
        raw_kw["marker"] = "o"
        raw_kw["markersize"] = 3.5
        raw_kw["markerfacecolor"] = "#a8bdd4"
        raw_kw["markeredgecolor"] = "#8fa8c4"
    ax.plot(times, scores, **raw_kw)
    ax.plot(
        times,
        smoothed,
        color="#2b5b84",
        linewidth=2.4,
        label=f"Exponentially smoothed (α={alpha:.2f})",
        zorder=2,
    )

    ax.set_title(f"Temporal Evolution of Sentiment — {entity_label}")
    ax.set_xlabel("Time")
    ax.set_ylabel("Sentiment score (signed, [-1, 1])")
    ax.set_ylim(-1.0, 1.0)
    ax.set_yticks([-1.0, -0.75, -0.5, -0.25, 0.0, 0.25, 0.5, 0.75, 1.0])
    ax.grid(True, linestyle="--", alpha=0.3)
    ax.legend(loc="upper left")

    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m-%d"))
    fig.autofmt_xdate()

    fig.tight_layout()
    output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output, dpi=150)
    plt.close(fig)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument(
        "--base-url",
        type=str,
        help="Storage service base URL (e.g. http://127.0.0.1:8020); uses /entity/.../history",
    )
    src.add_argument("--input", type=Path, help="JSON file (history, /changes export, or graph_change_examples.json)")

    p.add_argument("--entity", type=str, help="Entity id (required for --base-url and most --input modes)")
    p.add_argument(
        "--window",
        type=str,
        default="14d",
        help="History window when using --base-url without --changes-from (e.g. 14d, 336h)",
    )
    p.add_argument(
        "--changes-from",
        type=str,
        default=None,
        help="ISO time lower bound; with --base-url and --entity, uses GET /changes instead of /history",
    )
    p.add_argument(
        "--changes-to",
        type=str,
        default=None,
        help="ISO time upper bound (required if --changes-from is set)",
    )
    p.add_argument(
        "--examples-bundle",
        action="store_true",
        help="Treat --input as graph_change_examples.json (keyed scenarios)",
    )
    p.add_argument("--alpha", type=float, default=0.20, help="EWMA alpha for smoothed series")
    p.add_argument(
        "--output",
        type=Path,
        default=Path(__file__).resolve().parent / "sentiment_plot.png",
    )
    return p.parse_args()


def main() -> None:
    args = parse_args()
    if args.base_url:
        if not args.entity:
            raise SystemExit("--entity is required with --base-url")
        if args.changes_from:
            if not args.changes_to:
                raise SystemExit("--changes-to is required when using --changes-from")
            times, scores = _history_from_changes_api(
                args.base_url, args.entity, args.changes_from, args.changes_to
            )
        else:
            times, scores = _history_from_api(args.base_url, args.entity, args.window)
        label = args.entity
    else:
        assert args.input is not None
        if not args.input.is_file():
            raise SystemExit(f"Input not found: {args.input}")
        if args.examples_bundle and not args.entity:
            raise SystemExit("--entity is required with --examples-bundle")
        times, scores = _load_input_file(args.input, args.entity, args.examples_bundle)
        label = args.entity or "aggregate"

    plot_sentiment(times, scores, entity_label=label, alpha=args.alpha, output=args.output)
    print(f"Wrote {args.output.resolve()} ({len(times)} points)", file=sys.stderr)


if __name__ == "__main__":
    main()
