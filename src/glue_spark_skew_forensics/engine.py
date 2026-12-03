"""Spark stage skew forensic engine and join-strategy crossover simulator."""

from __future__ import annotations

import math
import random
from dataclasses import dataclass
from typing import Any

from .config import AuditPolicy


@dataclass(frozen=True)
class TaskMetric:
    task_id: int
    partition_id: int
    records_read: int
    shuffle_bytes: int
    spill_bytes: int


def generate_stage_tasks(
    policy: AuditPolicy, hot_key_share: float = 0.62
) -> list[TaskMetric]:
    """Generate deterministic skewed Spark stage task metrics."""
    policy.validate()
    if not (0.05 <= hot_key_share <= 0.95):
        raise ValueError("hot_key_share must be in [0.05, 0.95]")
    rng = random.Random(policy.seed)
    total_records = policy.sample_size * 1000
    hot_records = int(total_records * hot_key_share)
    rest_records = total_records - hot_records
    n_tasks = 32
    tasks: list[TaskMetric] = []
    for idx in range(n_tasks):
        if idx == 0:
            recs = hot_records
        else:
            base = rest_records // (n_tasks - 1)
            jitter = rng.randint(-max(1, base // 10), max(1, base // 10))
            recs = max(100, base + jitter)
        shuf = recs * 256
        spill = max(0, shuf - 8_000_000)
        tasks.append(TaskMetric(idx, idx, recs, shuf, spill))
    return tasks


def gini_coefficient(values: list[int]) -> float:
    """Compute Gini skew index over task record counts."""
    if not values:
        raise ValueError("values cannot be empty")
    ordered = sorted(values)
    n = len(ordered)
    total = sum(ordered)
    if total == 0:
        return 0.0
    weighted = sum((i + 1) * v for i, v in enumerate(ordered))
    return round((2.0 * weighted) / (n * total) - (n + 1) / n, 4)


def simulate_join_strategies(
    tasks: list[TaskMetric],
    dim_table_mb: float = 18.0,
    salt_factor: int = 8,
) -> dict[str, Any]:
    """Compare naive shuffle, broadcast join, salted join, and AQE split."""
    if dim_table_mb <= 0 or salt_factor < 2:
        raise ValueError("dim_table_mb must be positive and salt_factor >= 2")
    recs = [t.records_read for t in tasks]
    median_recs = sorted(recs)[len(recs) // 2]
    max_recs = max(recs)
    skew_ratio = round(max_recs / max(1, median_recs), 2)
    gini = gini_coefficient(recs)
    total_shuffle_mb = round(sum(t.shuffle_bytes for t in tasks) / 1_000_000, 2)
    spilled_tasks = sum(1 for t in tasks if t.spill_bytes > 0)

    # Broadcast avoids fact-table shuffle; cost scales with executor fan-out
    broadcast_bytes_mb = round(dim_table_mb * 8.0, 2)
    # Salting replicates dimension side by salt_factor AND still shuffles fact table
    salted_bytes_mb = round(total_shuffle_mb + (dim_table_mb * salt_factor * 4.0), 2)
    aqe_bytes_mb = round(total_shuffle_mb * 1.08, 2)
    salt_vs_broadcast_ratio = round(salted_bytes_mb / max(1.0, broadcast_bytes_mb), 2)

    winner = "broadcast" if broadcast_bytes_mb < salted_bytes_mb else "salted"
    return {
        "task_count": len(tasks),
        "skew_ratio_max_to_median": skew_ratio,
        "gini_index": gini,
        "spilled_tasks": spilled_tasks,
        "naive_shuffle_mb": total_shuffle_mb,
        "broadcast_transfer_mb": broadcast_bytes_mb,
        "salted_transfer_mb": salted_bytes_mb,
        "aqe_transfer_mb": aqe_bytes_mb,
        "salt_vs_broadcast_ratio": salt_vs_broadcast_ratio,
        "recommended_strategy": winner,
    }


def run_full_audit(policy: AuditPolicy | None = None) -> dict[str, Any]:
    pol = policy or AuditPolicy()
    tasks = generate_stage_tasks(pol, hot_key_share=0.62)
    small_dim = simulate_join_strategies(tasks, dim_table_mb=18.0, salt_factor=8)
    large_dim = simulate_join_strategies(tasks, dim_table_mb=420.0, salt_factor=8)
    mild_tasks = generate_stage_tasks(pol, hot_key_share=0.18)
    mild_dim = simulate_join_strategies(mild_tasks, dim_table_mb=18.0, salt_factor=4)
    # Resolution floor on 32 partitions
    resolution_floor_pct = round(100.0 / len(tasks), 2)
    return {
        "headline_metric_name": "salt_vs_broadcast_ratio",
        "headline_metric_value": small_dim["salt_vs_broadcast_ratio"],
        "uncomfortable_finding": (
            f"Salting lost to broadcast by {small_dim['salt_vs_broadcast_ratio']}x "
            f"in total transfer bytes on an 18 MB dimension table."
        ),
        "small_dim_scenario": small_dim,
        "large_dim_scenario": large_dim,
        "mild_skew_scenario": mild_dim,
        "resolution_floor_pct": resolution_floor_pct,
    }
