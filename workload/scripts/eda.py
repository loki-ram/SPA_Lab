"""Exploratory data analysis for the Elasticsearch observability indices.

Run from the repository root:
    python workload/scripts/eda.py

The script writes CSV summaries, a JSON summary, and PNG charts to reports/eda.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from elasticsearch import Elasticsearch, helpers


ROOT = Path(__file__).resolve().parents[2]
OUTPUT_DIR = ROOT / "reports" / "eda"
ES_URL = os.environ.get("ES_HOST", "http://127.0.0.1:9200")
TIME_FIELD = "@timestamp"


def fetch_documents(es: Elasticsearch, index_pattern: str) -> pd.DataFrame:
    """Read all documents matching an index pattern using Elasticsearch scan."""
    if not es.indices.exists(index=index_pattern):
        print(f"No index found for {index_pattern}")
        return pd.DataFrame()

    documents = [
        hit["_source"]
        for hit in helpers.scan(
            es,
            index=index_pattern,
            query={"query": {"match_all": {}}},
            preserve_order=False,
            request_timeout=60,
        )
    ]
    frame = pd.json_normalize(documents)
    if TIME_FIELD in frame.columns:
        frame[TIME_FIELD] = pd.to_datetime(frame[TIME_FIELD], unit="ms", errors="coerce")
    return frame


def save_csv(frame: pd.DataFrame, name: str) -> None:
    frame.to_csv(OUTPUT_DIR / name, index=False)


def plot_latency(telemetry: pd.DataFrame) -> None:
    if "latency_ms" not in telemetry:
        return
    values = telemetry["latency_ms"].dropna()
    if values.empty:
        return
    plt.figure(figsize=(10, 5))
    plt.hist(values, bins=30, edgecolor="black")
    plt.title("Telemetry latency distribution")
    plt.xlabel("Latency (ms)")
    plt.ylabel("Events")
    plt.tight_layout()
    plt.savefig(OUTPUT_DIR / "latency_distribution.png", dpi=150)
    plt.close()


def plot_stage_latency(telemetry: pd.DataFrame) -> None:
    required = {"stage", "latency_ms"}
    if not required.issubset(telemetry.columns):
        return
    summary = (
        telemetry.groupby("stage", dropna=False)["latency_ms"]
        .agg(["count", "mean", "median", "max"])
        .sort_values("mean", ascending=False)
    )
    summary.plot(kind="bar", y=["mean", "median"], figsize=(10, 5))
    plt.title("Latency by stage")
    plt.xlabel("Stage")
    plt.ylabel("Latency (ms)")
    plt.xticks(rotation=30, ha="right")
    plt.tight_layout()
    plt.savefig(OUTPUT_DIR / "latency_by_stage.png", dpi=150)
    plt.close()


def plot_events_over_time(telemetry: pd.DataFrame) -> None:
    if TIME_FIELD not in telemetry or telemetry[TIME_FIELD].dropna().empty:
        return
    events = telemetry.set_index(TIME_FIELD).resample("1min").size()
    events.plot(figsize=(12, 5), marker="o")
    plt.title("Telemetry events per minute")
    plt.xlabel("Time")
    plt.ylabel("Events")
    plt.tight_layout()
    plt.savefig(OUTPUT_DIR / "events_per_minute.png", dpi=150)
    plt.close()


def analyze(telemetry: pd.DataFrame, metrics: pd.DataFrame, traces: pd.DataFrame) -> dict:
    summary: dict = {
        "row_counts": {
            "telemetry": len(telemetry),
            "metrics": len(metrics),
            "traces": len(traces),
        },
        "missing_values": {},
        "telemetry": {},
    }

    for name, frame in (
        ("telemetry", telemetry),
        ("metrics", metrics),
        ("traces", traces),
    ):
        if not frame.empty:
            missing = frame.isna().sum().sort_values(ascending=False)
            summary["missing_values"][name] = {
                str(key): int(value) for key, value in missing[missing > 0].items()
            }

    if telemetry.empty:
        return summary

    if "stage" in telemetry:
        save_csv(telemetry["stage"].value_counts().rename("events").reset_index(), "events_by_stage.csv")
    if "status" in telemetry:
        save_csv(telemetry["status"].value_counts().rename("events").reset_index(), "events_by_status.csv")

    if "latency_ms" in telemetry:
        latency = telemetry["latency_ms"].dropna()
        summary["telemetry"]["latency_ms"] = {
            "count": int(latency.count()),
            "mean": float(latency.mean()),
            "median": float(latency.median()),
            "p95": float(latency.quantile(0.95)),
            "p99": float(latency.quantile(0.99)),
            "max": float(latency.max()),
        }
        if {"stage", "latency_ms"}.issubset(telemetry.columns):
            by_stage = telemetry.groupby("stage")["latency_ms"].agg(
                count="count", mean="mean", median="median", p95=lambda values: values.quantile(0.95)
            )
            save_csv(by_stage.reset_index(), "latency_by_stage.csv")

    if {"stage", "total_tokens"}.issubset(telemetry.columns):
        save_csv(
            telemetry.groupby("stage")["total_tokens"]
            .agg(["count", "mean", "sum"])
            .reset_index(),
            "tokens_by_stage.csv",
        )

    if {"stage", "retrieval_count"}.issubset(telemetry.columns):
        save_csv(
            telemetry.groupby("stage")["retrieval_count"]
            .agg(["count", "mean", "median", "min", "max"])
            .reset_index(),
            "retrieval_by_stage.csv",
        )

    if "status" in telemetry:
        failed = telemetry["status"].astype("string").str.lower().isin(["error", "failed", "failure"])
        summary["telemetry"]["failure_rate"] = float(failed.mean())

    plot_latency(telemetry)
    plot_stage_latency(telemetry)
    plot_events_over_time(telemetry)
    return summary


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    es = Elasticsearch(ES_URL)
    if not es.ping():
        raise RuntimeError(f"Cannot connect to Elasticsearch at {ES_URL}")

    telemetry = fetch_documents(es, "llm-telemetry-*")
    metrics = fetch_documents(es, "llm-metrics-*")
    traces = fetch_documents(es, "llm-traces-*")

    save_csv(telemetry, "telemetry.csv")
    save_csv(metrics, "metrics.csv")
    save_csv(traces, "traces.csv")
    summary = analyze(telemetry, metrics, traces)
    (OUTPUT_DIR / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    print(json.dumps(summary, indent=2))
    print(f"\nEDA output written to: {OUTPUT_DIR}")


if __name__ == "__main__":
    main()
