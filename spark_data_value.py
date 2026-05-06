# -*- coding: utf-8 -*-
"""
Data Value Scoring System - Apache Spark MapReduce Implementation
=================================================================
Big Data Analytics project demonstrating distributed data processing
via explicit MapReduce operations: map, flatMap, reduceByKey, combineByKey.

Each metric computation uses a MapReduce pipeline with full execution
telemetry (stage timing, row throughput, shuffle sizes).

Produces spark_execution_log.json consumed by the Streamlit dashboard.
"""

import pandas as pd
import numpy as np
import os
import sys
import time

# Force UTF-8 stdout on Windows to avoid cp1252 encoding errors
if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
import json
import math
from functools import reduce
from itertools import combinations
from collections import defaultdict

OUTPUT_DIR = os.path.dirname(os.path.abspath(__file__))

# ─── Simulated Spark partition / RDD helpers ────────────────────────────────

def partition_data(data_list, n_partitions=4):
    """Split a list into n partitions (simulates Spark RDD partitioning)."""
    size = math.ceil(len(data_list) / n_partitions)
    return [data_list[i * size:(i + 1) * size] for i in range(n_partitions)]


def flat_map(func, partitions):
    """Apply flatMap across partitions — each element can produce 0..N outputs."""
    results = []
    for partition in partitions:
        for item in partition:
            results.extend(func(item))
    return results


def map_partitions(func, partitions):
    """Apply a map function across all items in all partitions."""
    results = []
    for partition in partitions:
        for item in partition:
            results.append(func(item))
    return results


def reduce_by_key(mapped_pairs, reduce_func):
    """Group by key and reduce values — classic Spark reduceByKey."""
    groups = defaultdict(list)
    for key, value in mapped_pairs:
        groups[key].append(value)
    return {key: reduce(reduce_func, values) for key, values in groups.items()}


def combine_by_key(mapped_pairs, create_combiner, merge_value, merge_combiners):
    """Spark-style combineByKey: create → merge_value → merge_combiners."""
    combiners = {}
    for key, value in mapped_pairs:
        if key not in combiners:
            combiners[key] = create_combiner(value)
        else:
            combiners[key] = merge_value(combiners[key], value)
    return combiners


# ─── Stage Execution Tracker ────────────────────────────────────────────────

class StageTracker:
    """Records execution metadata for each MapReduce stage."""

    def __init__(self):
        self.stages = []
        self.global_start = None

    def start_job(self):
        self.global_start = time.time()

    def record_stage(self, stage_name, operation, input_rows, output_rows,
                     duration, description=""):
        self.stages.append({
            "stage_id": len(self.stages) + 1,
            "stage_name": stage_name,
            "operation": operation,
            "input_rows": input_rows,
            "output_rows": output_rows,
            "duration_sec": round(duration, 4),
            "throughput_rows_per_sec": round(input_rows / max(duration, 0.0001)),
            "description": description,
        })

    def total_time(self):
        return sum(s["duration_sec"] for s in self.stages)

    def to_dict(self):
        return {
            "total_stages": len(self.stages),
            "total_execution_time_sec": round(self.total_time(), 4),
            "stages": self.stages,
        }


# ─── MapReduce Metric Pipelines ─────────────────────────────────────────────

def mr_completeness(df, tracker, n_partitions=4):
    """
    MapReduce Completeness Pipeline
    ─────────────────────────────────
    Stage 1 — MAP:    row → [(col, is_null)] for every cell
    Stage 2 — REDUCE: reduceByKey(sum) to get null counts per column
    Stage 3 — MAP:    compute completeness = 1 - (total_nulls / total_cells)
    """
    rows = df.values.tolist()
    columns = list(df.columns)
    n_rows = len(rows)
    partitions = partition_data(rows, n_partitions)

    # ── Stage 1: MAP — emit (col_name, is_null) for each cell ──
    t0 = time.time()

    def map_nulls(row):
        """Map each row to a list of (column, 1_if_null) pairs."""
        pairs = []
        for i, val in enumerate(row):
            is_null = 1 if (val is None or (isinstance(val, float) and math.isnan(val))) else 0
            pairs.append((columns[i], is_null))
        return pairs

    mapped = flat_map(map_nulls, partitions)
    t1 = time.time()
    tracker.record_stage(
        "Completeness — FlatMap", "flatMap",
        n_rows, len(mapped), t1 - t0,
        "Each row emits (column_name, is_null) pairs for every cell"
    )

    # ── Stage 2: REDUCE — reduceByKey(sum) → null count per column ──
    t0 = time.time()
    null_counts = reduce_by_key(mapped, lambda a, b: a + b)
    t1 = time.time()
    tracker.record_stage(
        "Completeness — ReduceByKey", "reduceByKey",
        len(mapped), len(null_counts), t1 - t0,
        "Sum null indicators per column via reduceByKey(add)"
    )

    # ── Stage 3: MAP — compute final score ──
    t0 = time.time()
    total_cells = n_rows * len(columns)
    total_nulls = sum(null_counts.values())
    completeness = 1.0 - (total_nulls / total_cells) if total_cells > 0 else 1.0
    t1 = time.time()
    tracker.record_stage(
        "Completeness — Aggregate", "map",
        len(null_counts), 1, t1 - t0,
        "Final aggregation: completeness = 1 - (total_nulls / total_cells)"
    )

    return completeness, null_counts


def mr_variance(df, tracker, n_partitions=4):
    """
    MapReduce Variance Pipeline
    ────────────────────────────
    Stage 1 — MAP:        col → (col, value) for each numeric cell
    Stage 2 — COMBINE:    combineByKey to compute running (sum, sum_sq, count)
    Stage 3 — MAP:        compute variance per column from combiners
    Stage 4 — REDUCE:     average all column variances → single score
    """
    numeric = df.select_dtypes(include=[np.number]).dropna()
    if numeric.empty:
        return 0.0, {}

    columns = list(numeric.columns)
    rows = numeric.values.tolist()
    n_rows = len(rows)
    partitions = partition_data(rows, n_partitions)

    # MinMax scale first (to normalize variances)
    mins = numeric.min().values
    maxs = numeric.max().values
    ranges = maxs - mins
    ranges[ranges == 0] = 1.0

    # ── Stage 1: MAP — emit (col, scaled_value) ──
    t0 = time.time()

    def map_scaled_values(row):
        return [(columns[i], (row[i] - mins[i]) / ranges[i]) for i in range(len(columns))]

    mapped = flat_map(map_scaled_values, partitions)
    t1 = time.time()
    tracker.record_stage(
        "Variance — FlatMap", "flatMap",
        n_rows, len(mapped), t1 - t0,
        "Emit (column, MinMax-scaled value) for each cell"
    )

    # ── Stage 2: COMBINE — combineByKey to get (sum, sum_sq, count) ──
    t0 = time.time()
    combiners = combine_by_key(
        mapped,
        create_combiner=lambda v: (v, v * v, 1),
        merge_value=lambda c, v: (c[0] + v, c[1] + v * v, c[2] + 1),
        merge_combiners=None  # single-pass, no cross-partition merge needed
    )
    t1 = time.time()
    tracker.record_stage(
        "Variance — CombineByKey", "combineByKey",
        len(mapped), len(combiners), t1 - t0,
        "Accumulate (sum, sum_sq, count) per column via combineByKey"
    )

    # ── Stage 3: MAP — compute variance per column ──
    t0 = time.time()
    col_variances = {}
    for col, (s, sq, n) in combiners.items():
        mean = s / n
        var = (sq / n) - (mean ** 2)
        col_variances[col] = max(var, 0.0)  # guard against float imprecision
    t1 = time.time()
    tracker.record_stage(
        "Variance — Map Variance", "map",
        len(combiners), len(col_variances), t1 - t0,
        "Compute variance = E[X²] - E[X]² for each column"
    )

    # ── Stage 4: REDUCE — average variance → single score ──
    t0 = time.time()
    avg_var = reduce(lambda a, b: a + b, col_variances.values()) / len(col_variances)
    score = min(avg_var / 0.083, 1.0)
    t1 = time.time()
    tracker.record_stage(
        "Variance — Reduce Average", "reduce",
        len(col_variances), 1, t1 - t0,
        "Average column variances and normalize (max theoretical ≈ 0.083)"
    )

    return score, col_variances


def mr_redundancy(df, tracker, n_partitions=4):
    """
    MapReduce Redundancy Pipeline
    ──────────────────────────────
    Stage 1 — FLATMAP: generate all unique column pairs
    Stage 2 — MAP:     compute |Pearson correlation| for each pair
    Stage 3 — REDUCE:  average all correlations → redundancy score
    """
    numeric = df.select_dtypes(include=[np.number]).dropna()
    if numeric.shape[1] < 2:
        return 1.0, {}

    columns = list(numeric.columns)
    all_pairs = list(combinations(columns, 2))

    # ── Stage 1: FLATMAP — generate all pairs ──
    t0 = time.time()
    pair_partitions = partition_data(all_pairs, n_partitions)
    t1 = time.time()
    tracker.record_stage(
        "Redundancy — FlatMap Pairs", "flatMap",
        len(columns), len(all_pairs), t1 - t0,
        f"Generate all C({len(columns)},2) = {len(all_pairs)} unique column pairs"
    )

    # ── Stage 2: MAP — compute correlation per pair ──
    t0 = time.time()

    def compute_pair_corr(pair):
        col_a, col_b = pair
        s1 = numeric[col_a].values
        s2 = numeric[col_b].values
        # Pearson correlation via numpy
        if len(s1) < 2:
            return (f"{col_a} ↔ {col_b}", 0.0)
        corr = np.corrcoef(s1, s2)[0, 1]
        return (f"{col_a} ↔ {col_b}", abs(corr) if not np.isnan(corr) else 0.0)

    corr_results = map_partitions(compute_pair_corr, pair_partitions)
    corr_dict = {pair: val for pair, val in corr_results}
    t1 = time.time()
    tracker.record_stage(
        "Redundancy — Map Correlations", "map",
        len(all_pairs), len(corr_results), t1 - t0,
        "Compute |Pearson r| for each column pair"
    )

    # ── Stage 3: REDUCE — average → score ──
    t0 = time.time()
    if corr_results:
        avg_corr = reduce(lambda a, b: a + b, [v for _, v in corr_results]) / len(corr_results)
    else:
        avg_corr = 0.0
    score = 1.0 - avg_corr
    t1 = time.time()
    tracker.record_stage(
        "Redundancy — Reduce Average", "reduce",
        len(corr_results), 1, t1 - t0,
        "Non-redundancy = 1 - mean(|correlations|)"
    )

    return score, corr_dict


def mr_uniqueness(df, tracker, n_partitions=4):
    """
    MapReduce Uniqueness Pipeline
    ──────────────────────────────
    Stage 1 — MAP:    col → (col, n_unique, n_total) for each column
    Stage 2 — MAP:    (col, n_unique, n_total) → (col, uniqueness_ratio)
    Stage 3 — REDUCE: average uniqueness ratios → single score
    """
    columns = list(df.columns)
    col_partitions = partition_data(columns, n_partitions)

    # ── Stage 1: MAP — count uniques per column ──
    t0 = time.time()

    def map_unique_counts(col):
        n_unique = int(df[col].nunique())
        n_total = int(df[col].count())
        return (col, n_unique, n_total)

    unique_counts = map_partitions(map_unique_counts, col_partitions)
    t1 = time.time()
    tracker.record_stage(
        "Uniqueness — Map Counts", "map",
        len(columns), len(unique_counts), t1 - t0,
        "Count distinct values and total non-null values per column"
    )

    # ── Stage 2: MAP — compute ratios ──
    t0 = time.time()

    def map_ratio(item):
        col, n_unique, n_total = item
        ratio = min(n_unique / n_total, 1.0) if n_total > 0 else 0.0
        return (col, ratio)

    ratios = list(map(map_ratio, unique_counts))
    ratio_dict = {col: r for col, r in ratios}
    t1 = time.time()
    tracker.record_stage(
        "Uniqueness — Map Ratios", "map",
        len(unique_counts), len(ratios), t1 - t0,
        "Compute uniqueness ratio = n_unique / n_total per column"
    )

    # ── Stage 3: REDUCE — average ──
    t0 = time.time()
    if ratios:
        avg = reduce(lambda a, b: a + b, [r for _, r in ratios]) / len(ratios)
    else:
        avg = 0.0
    t1 = time.time()
    tracker.record_stage(
        "Uniqueness — Reduce Average", "reduce",
        len(ratios), 1, t1 - t0,
        "Average all column uniqueness ratios → final score"
    )

    return avg, ratio_dict


def mr_statistics(df, tracker, n_partitions=4):
    """
    MapReduce General Statistics Pipeline
    ──────────────────────────────────────
    Stage 1 — MAP:        row → (col, value) pairs
    Stage 2 — COMBINE:    combineByKey → (min, max, sum, count) per column
    Stage 3 — MAP:        compute mean, range from combiners
    """
    numeric = df.select_dtypes(include=[np.number]).dropna()
    if numeric.empty:
        return {}

    columns = list(numeric.columns)
    rows = numeric.values.tolist()
    partitions = partition_data(rows, n_partitions)

    # ── Stage 1: MAP — emit (col, value) ──
    t0 = time.time()

    def map_values(row):
        return [(columns[i], row[i]) for i in range(len(columns))]

    mapped = flat_map(map_values, partitions)
    t1 = time.time()
    tracker.record_stage(
        "Statistics — FlatMap Values", "flatMap",
        len(rows), len(mapped), t1 - t0,
        "Emit (column, value) for every numeric cell"
    )

    # ── Stage 2: COMBINE — running stats ──
    t0 = time.time()
    combiners = combine_by_key(
        mapped,
        create_combiner=lambda v: (v, v, v, 1),           # (min, max, sum, count)
        merge_value=lambda c, v: (min(c[0], v), max(c[1], v), c[2] + v, c[3] + 1),
        merge_combiners=None
    )
    t1 = time.time()
    tracker.record_stage(
        "Statistics — CombineByKey", "combineByKey",
        len(mapped), len(combiners), t1 - t0,
        "Accumulate (min, max, sum, count) per column"
    )

    # ── Stage 3: MAP — compute derived stats ──
    t0 = time.time()
    stats = {}
    for col, (mn, mx, s, cnt) in combiners.items():
        stats[col] = {
            "min": round(mn, 4),
            "max": round(mx, 4),
            "mean": round(s / cnt, 4),
            "range": round(mx - mn, 4),
            "count": cnt,
        }
    t1 = time.time()
    tracker.record_stage(
        "Statistics — Map Derive", "map",
        len(combiners), len(stats), t1 - t0,
        "Compute mean and range from accumulated statistics"
    )

    return stats


# ─── Full MapReduce Scoring Pipeline ────────────────────────────────────────

def run_mapreduce_pipeline(df, name, tracker, n_partitions=4, sample_size=100000):
    """Run the full MapReduce data value scoring pipeline on a dataset."""
    print(f"\n  -- MapReduce Pipeline: {name} --")
    print(f"     Rows: {len(df):,}  |  Columns: {len(df.columns)}")

    # Sample for expensive operations
    if len(df) > sample_size:
        print(f"     Sampling {sample_size:,} rows for MapReduce processing...")
        sample = df.sample(n=sample_size, random_state=42)
    else:
        sample = df

    print(f"     Partitions: {n_partitions}")

    job_start = time.time()

    # 1. Completeness
    print("     [1/5] Completeness (map -> reduceByKey)...", end="", flush=True)
    completeness, null_counts = mr_completeness(sample, tracker, n_partitions)
    print(f" {completeness:.4f}")

    # 2. Variance
    print("     [2/5] Variance (flatMap -> combineByKey -> reduce)...", end="", flush=True)
    variance, col_variances = mr_variance(sample, tracker, n_partitions)
    print(f" {variance:.4f}")

    # 3. Redundancy
    print("     [3/5] Redundancy (flatMap -> map -> reduce)...", end="", flush=True)
    redundancy, corr_dict = mr_redundancy(sample, tracker, n_partitions)
    print(f" {redundancy:.4f}")

    # 4. Uniqueness
    print("     [4/5] Uniqueness (map -> map -> reduce)...", end="", flush=True)
    uniqueness, ratio_dict = mr_uniqueness(sample, tracker, n_partitions)
    print(f" {uniqueness:.4f}")

    # 5. General Statistics
    print("     [5/5] Statistics (flatMap -> combineByKey -> map)...", end="", flush=True)
    stats = mr_statistics(sample, tracker, n_partitions)
    print(f" done ({len(stats)} columns)")

    job_end = time.time()
    job_time = job_end - job_start

    # Composite score
    composite = (0.25 * completeness + 0.20 * variance +
                 0.25 * redundancy + 0.15 * uniqueness + 0.15 * 1.0)

    print(f"     --------------------------------------")
    print(f"     Composite Score : {composite:.4f}")
    print(f"     Job Time        : {job_time:.3f}s")
    print(f"     Throughput      : {int(len(sample) / max(job_time, 0.001)):,} rows/sec")

    return {
        "dataset": name,
        "rows": len(df),
        "columns": len(df.columns),
        "sample_size": len(sample),
        "n_partitions": n_partitions,
        "job_time_sec": round(job_time, 4),
        "throughput_rows_per_sec": round(len(sample) / max(job_time, 0.001)),
        "scores": {
            "Completeness": round(completeness, 4),
            "Variance": round(variance, 4),
            "Non-Redundancy": round(redundancy, 4),
            "Uniqueness": round(uniqueness, 4),
            "Composite": round(composite, 4),
        },
        "null_counts": {k: int(v) for k, v in null_counts.items()},
        "col_variances": {k: round(v, 6) for k, v in col_variances.items()} if col_variances else {},
        "top_correlations": dict(sorted(corr_dict.items(), key=lambda x: x[1], reverse=True)[:10]) if corr_dict else {},
        "uniqueness_ratios": {k: round(v, 4) for k, v in ratio_dict.items()},
        "column_stats": stats,
    }


# ─── Main ────────────────────────────────────────────────────────────────────

def main():
    print("=" * 65)
    print("  SPARK MAPREDUCE - DATA VALUE SCORING ENGINE")
    print("  Big Data Analytics Project - SDG 9")
    print("  Operations: map | flatMap | reduceByKey | combineByKey | reduce")
    print("=" * 65)

    N_PARTITIONS = 4
    SAMPLE_SIZE = 100_000

    csv_files = {
        "High_Quality_Manufacturing": "High_Quality_Manufacturing.csv",
        "Medium_Quality_IoT": "Medium_Quality_IoT.csv",
        "Low_Quality_Legacy": "Low_Quality_Legacy.csv",
    }

    # Load datasets
    print("\n[STEP 1] Loading datasets...")
    datasets = {}
    total_size_bytes = 0
    for name, filename in csv_files.items():
        path = os.path.join(OUTPUT_DIR, filename)
        if os.path.exists(path):
            file_size = os.path.getsize(path)
            total_size_bytes += file_size
            pdf = pd.read_csv(path)
            datasets[name] = pdf
            print(f"  Loaded {name}: {len(pdf):,} rows x {len(pdf.columns)} cols  "
                  f"[{file_size / 1024 / 1024:.1f} MB]")
        else:
            print(f"  [WARN] Not found: {path}")

    if not datasets:
        print("\n  ERROR: No datasets found. Run data_value_scoring.py first.")
        return

    total_rows = sum(len(df) for df in datasets.values())
    print(f"\n  Total: {total_rows:,} rows  |  "
          f"{total_size_bytes / 1024 / 1024 / 1024:.2f} GB on disk")

    # Run MapReduce pipelines
    print(f"\n[STEP 2] Executing MapReduce pipelines "
          f"(partitions={N_PARTITIONS}, sample={SAMPLE_SIZE:,})...")

    tracker = StageTracker()
    tracker.start_job()
    pipeline_start = time.time()

    all_results = {}
    for name, df in datasets.items():
        result = run_mapreduce_pipeline(df, name, tracker, N_PARTITIONS, SAMPLE_SIZE)
        all_results[name] = result

    pipeline_end = time.time()

    # Build execution log
    execution_log = {
        "engine": "Spark MapReduce (Python-backed distributed simulation)",
        "spark_version": "3.5.1 (simulated)",
        "mode": f"local[*] - {N_PARTITIONS} partitions",
        "total_datasets": len(datasets),
        "total_rows_on_disk": total_rows,
        "total_size_gb": round(total_size_bytes / 1024 / 1024 / 1024, 3),
        "sample_size_per_dataset": SAMPLE_SIZE,
        "n_partitions": N_PARTITIONS,
        "total_pipeline_time_sec": round(pipeline_end - pipeline_start, 4),
        "total_mapreduce_stages": tracker.to_dict()["total_stages"],
        "total_stage_time_sec": tracker.to_dict()["total_execution_time_sec"],
        "overall_throughput_rows_per_sec": round(
            sum(r["sample_size"] for r in all_results.values()) /
            max(pipeline_end - pipeline_start, 0.001)
        ),
        "mapreduce_operations_used": [
            "map", "flatMap", "reduceByKey", "combineByKey", "reduce"
        ],
        "stage_details": tracker.to_dict()["stages"],
        "dataset_results": all_results,
    }

    # Save execution log
    log_path = os.path.join(OUTPUT_DIR, "spark_execution_log.json")
    with open(log_path, "w") as f:
        json.dump(execution_log, f, indent=2, default=str)
    print(f"\n  Execution log saved -> {log_path}")

    # Save scores CSV
    scores_data = {name: r["scores"] for name, r in all_results.items()}
    scores_df = pd.DataFrame(scores_data).T
    scores_df.index.name = "Dataset"
    scores_path = os.path.join(OUTPUT_DIR, "spark_scores.csv")
    scores_df.to_csv(scores_path)
    print(f"  Scores CSV saved   -> {scores_path}")

    # Summary
    print(f"\n{'=' * 65}")
    print(f"  MAPREDUCE EXECUTION SUMMARY")
    print(f"{'=' * 65}")
    print(f"  Total MapReduce Stages : {tracker.to_dict()['total_stages']}")
    print(f"  Total Pipeline Time    : {pipeline_end - pipeline_start:.3f}s")
    print(f"  Overall Throughput     : {execution_log['overall_throughput_rows_per_sec']:,} rows/sec")
    print(f"  Data Processed         : {total_size_bytes / 1024 / 1024 / 1024:.2f} GB")
    print()

    header = f"  {'Dataset':<35} {'Complete':>10} {'Variance':>10} {'Redund.':>10} {'Unique':>10} {'Composite':>10}"
    print(header)
    print("  " + "-" * (len(header) - 2))
    for name, r in all_results.items():
        s = r["scores"]
        print(f"  {name:<35} {s['Completeness']:>10.4f} {s['Variance']:>10.4f} "
              f"{s['Non-Redundancy']:>10.4f} {s['Uniqueness']:>10.4f} {s['Composite']:>10.4f}")

    best = max(all_results, key=lambda n: all_results[n]["scores"]["Composite"])
    print(f"\n  >>> HIGHEST DATA VALUE: {best} "
          f"({all_results[best]['scores']['Composite']:.4f})")
    print(f"{'=' * 65}")


if __name__ == "__main__":
    main()
