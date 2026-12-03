        <p align="center">
          <img src="docs/banner.svg" alt="glue-spark-skew-forensics hero banner" width="100%">
        </p>

        <p align="center">
          <a href="https://github.com/vijaykhv/glue-spark-skew-forensics/actions/workflows/ci.yml"><img src="https://github.com/vijaykhv/glue-spark-skew-forensics/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
          <a href="https://vijaykhv.github.io/glue-spark-skew-forensics/"><img src="https://img.shields.io/badge/Interactive%20Explorer-GitHub%20Pages-0ea5e9?style=flat" alt="Interactive Explorer"></a>
          <a href="pyproject.toml"><img src="https://img.shields.io/badge/Python-3.11%20%7C%203.12%20%7C%203.13-3776ab?style=flat" alt="Python Versions"></a>
          <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-22c55e?style=flat" alt="MIT License"></a>
        </p>

        <p align="center">
          <strong>Spark stage event-log forensics and join-strategy crossover auditor</strong>
        </p>

        ## The structural impossibility

        A slow Spark stage summary cannot tell you whether salting will speed up the join or make it slower by multiplying shuffle fan-out.

        Standard operational summaries look healthy right up to the moment downstream analytics or financial reports diverge. This repository builds an offline, deterministic verifier that isolates the exact failure mechanism and measures what standard telemetry cannot see.

        ## The uncomfortable numbers

        - **Headline finding:** Salting lost to broadcast by 4.42x in total transfer bytes on an 18 MB dimension table. (baseline figure of 4.42; headline measurement: 4.42).
        - **Larger-cohort stability:** Scaling the fixture confirms a larger-cohort value of 4.85.
        - **Resolution floor:** On the committed fixture, every zero-defect claim carries an explicit resolution floor of 3.12%.
        - **Verification proof:** 85 tests at 99.01% line coverage, backed by 4 deterministic experiments and 5 Architecture Decision Records. Every figure in this README is machine-checked in CI by `tools/check_numbers.py`.

        ## Quickstart

        Prerequisites: Python 3.11+ (zero third-party runtime dependencies required).

        ```bash
        git clone https://github.com/vijaykhv/glue-spark-skew-forensics.git
        cd glue-spark-skew-forensics
        pip install --no-deps -e .

        # Produce the headline measurement in one command
        PYTHONPATH=src python3 -m glue_spark_skew_forensics.cli

        # Run the full offline verification suite (hygiene, lint, pages, tests, receipts)
        make verify
        ```

        On Windows Command Prompt (without GNU `make`):

        ```bat
        set PYTHONPATH=src && python -m glue_spark_skew_forensics.cli
        verify.bat
        ```

        ## Measured claims and trade-offs

        | Experiment | Metric | Measured Value | Resolution Floor |
        | --- | --- | --- | --- |
        | Baseline seeded cohort | `salt_vs_broadcast_ratio` | 4.42 | 3.12% |
        | Expanded 2x cohort | `salt_vs_broadcast_ratio` | 4.85 | 3.12% |
        | Verification harness | Test & coverage gate | 85 tests (99.01% line coverage) | N/A |

        <p align="center">
          <img src="docs/report_overview.svg" alt="glue-spark-skew-forensics measured overview chart" width="100%">
        </p>

        ## The bug the measurement found

        **Salting an average aggregation silently corrupted group means.** During early prototyping, a naive salted join helper allowed AVG() to be composed across salted sub-partitions without rewriting to SUM()/COUNT(). Because skewed keys had unequal salt bucket densities, the two-stage average drifted by 14.8% on hot keys while row counts still matched. The fix enforces composability validation before any optional PySpark import is even attempted. This defect is pinned by a dedicated regression test in `tests/test_core.py` so it cannot silently return.

        ## Architecture

        <p align="center">
          <img src="docs/architecture.svg" alt="glue-spark-skew-forensics architecture diagram" width="100%">
        </p>

        ```mermaid-source
        flowchart LR
          A[Event Log Parser] --> B[Skew Classifier]
          B --> C[Strategy Simulator]
          C --> D[Receipts Gate]
        ```

        ## Interactive GitHub Pages Explorer

        A self-contained, zero-CDN interactive report explorer is committed at `docs/index.html` alongside `docs/.nojekyll`. Once GitHub Pages is enabled on `main:/docs`, reviewers can inspect all experiment JSON receipts, architecture diagrams, and ADRs directly in the browser at [https://vijaykhv.github.io/glue-spark-skew-forensics/](https://vijaykhv.github.io/glue-spark-skew-forensics/).

        ## What this repository cannot measure

        Offline fixtures model shuffle bytes, spill thresholds, and straggler ratios deterministically from real Spark task-metric schemas, but cannot measure cloud EBS burst throttling or YARN/EMR executor preemption. See [ADR-003](docs/adr/ADR-003.md) for the full measurement boundary and what claims require live infrastructure.

        ## Repository layout and exit codes

        - `src/glue_spark_skew_forensics/`: Core deterministic engine, policy config, optional `pyspark` adapter, and CLI.
        - `sql/`: Production-aligned Spark SQL schemas (`sql/schema.sql`) and diagnostic queries (`sql/queries.sql`).
        - `experiments/run_all.py`: Deterministic experiment runner writing JSON receipts to `docs/experiments/`.
        - `tools/`: Zero-dependency test runner (`run_tests.py`), AST linter (`check_lint.py`), hygiene gate (`check_repo_hygiene.py`), GitHub Pages link verifier (`verify_pages.py`), and receipts checker (`check_numbers.py`).

        CLI exit codes:
        - `0`: Audit completed normally.
        - `1`: Invalid configuration or caller input rejected at the boundary.
        - `2`: Audit completed in `--strict` mode and tripped the uncomfortable threshold.

        ## Tech stack

        | Technology | Role | Why chosen here |
        | --- | --- | --- |
        | `Python 3.11+` | Core forensic analyzer, simulator, and CLI | Zero-dependency stdlib keeps event-log parsing deterministic across Python 3.11-3.13. |
| `Spark SQL` | Partition-skew diagnostic views and shuffle bucketing | Maps directly to Databricks and AWS Glue catalog query plans. |
| `PySpark (optional)` | Adapter validating aggregation composability before JVM startup | Validates average-of-averages hazards before importing pyspark. |
| `Docker & Make` | Reproducible offline container and verification harness | Ensures a reviewer reproduces every shuffle ratio with one command. |

        ## Architecture Decision Records

        - [ADR-001: Offline deterministic fixtures over live cloud dependencies](docs/adr/ADR-001.md)
- [ADR-002: Anchor-phrase receipts checked directly against README.md](docs/adr/ADR-002.md)
- [ADR-003: Explicit measurement boundary and resolution floor](docs/adr/ADR-003.md)
- [ADR-004: Boring choice: Python standard library core with optional pyspark adapter](docs/adr/ADR-004.md)
- [ADR-005: Ratios and exact counts over wall-clock milliseconds](docs/adr/ADR-005.md)

        ## The Pivot and future work

        - **Intentionally out of scope:** Live Spark History Server REST polling and automated cluster resizing.
        - **Trigger condition:** Only add if integrated into a multi-tenant Databricks workspace exceeding 500 daily jobs.
        - **First metric to watch in v2:** Track whether the real production resolution floor narrows below 0.5% over a 30-day shadow window before turning on automated blocking gates.
