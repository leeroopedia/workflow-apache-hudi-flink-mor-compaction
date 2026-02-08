# Apache Hudi Flink MOR Compaction

> Compact Merge-on-Read (MOR) Hudi tables using Apache Flink — merge delta log files into optimized base Parquet files to restore read performance.

## Overview

### What is this?

MOR (Merge-on-Read) Hudi tables write updates as small delta log files for fast ingestion. Over time these log files accumulate and queries slow down because each read must merge logs with base files on the fly. Compaction solves this by merging the accumulated log files back into base Parquet files, restoring columnar read performance.

### Why use this?

Without compaction, MOR table read latency grows proportionally with the number of unmerged log files per file group. This workflow automates the compaction process using Apache Flink, allowing you to run it as a one-shot job, a scheduled process, or a continuously running service alongside your write pipeline.

### When to use this?

Use this workflow when you have a MOR Hudi table with degrading read performance due to accumulated delta logs. It is especially useful for:

- Tables with high update rates that generate many log files
- Scenarios where read-optimized query latency is becoming unacceptable
- Scheduled maintenance windows for data lake table optimization
- Continuous compaction alongside streaming write pipelines

**Example use cases:**
- Nightly compaction of an event-driven MOR table after a day of streaming writes
- Continuous compaction service running in parallel with a Kafka-to-Hudi pipeline
- Ad-hoc compaction targeting specific instants after a large batch update

---

## Quick Start

### Prerequisites

- Python 3.10+
- Apache Flink 1.17+ (installed and on PATH, or specify `--flink-home`)
- Apache Hudi Flink bundle JAR (set `HUDI_FLINK_BUNDLE` env var or pass `--hudi-bundle-jar`)
- An existing MOR Hudi table with pending compaction instants

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-apache-hudi-flink-mor-compaction.git
cd workflow-apache-hudi-flink-mor-compaction
pip install -r requirements.txt
```

### Basic Usage

```bash
# Validate your configuration
python scripts/validate_config.py --config config/default.yaml

# Dry run — see the Flink command without executing
python scripts/run_compaction.py --config config/default.yaml \
    --table-path hdfs:///user/hudi/my_table \
    --delta-commits 10 --dry-run

# Run compaction
python scripts/run_compaction.py --config config/default.yaml \
    --table-path hdfs:///user/hudi/my_table \
    --delta-commits 10

# Inspect the table timeline
python scripts/inspect_timeline.py --table-path /path/to/hudi/table
```

---

## Project Structure

```
workflow-apache-hudi-flink-mor-compaction/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── default.yaml              # Default compaction configuration
├── src/
│   ├── __init__.py
│   ├── config/
│   │   ├── __init__.py
│   │   └── compaction_config.py   # Configuration model and YAML loader
│   ├── compaction/
│   │   ├── __init__.py
│   │   ├── assessor.py            # Step 1: Assess compaction need
│   │   ├── planner.py             # Step 2: Generate/select compaction plan
│   │   ├── executor.py            # Steps 3-4: Configure and execute Flink job
│   │   └── committer.py           # Step 5: Commit and clean
│   ├── pipeline/
│   │   ├── __init__.py
│   │   └── compaction_pipeline.py # End-to-end pipeline orchestrator
│   └── utils/
│       ├── __init__.py
│       └── timeline.py            # Hudi timeline inspection utilities
├── scripts/
│   ├── run_compaction.py          # Main entry point
│   ├── inspect_timeline.py        # Timeline inspection tool
│   └── validate_config.py         # Configuration validator
└── tests/
    ├── __init__.py
    ├── test_config.py             # Configuration tests
    ├── test_assessor.py           # Assessment logic tests
    ├── test_planner.py            # Plan selection tests
    └── test_committer.py          # Commit logic tests
```

**Why this structure?** The workflow has five distinct steps (assess, plan, execute, commit, clean) that map naturally to separate modules under `src/compaction/`. The `pipeline/` module ties them together, while `config/` handles the configuration that drives all steps. This mirrors the separation of concerns in the Hudi source code, where `CompactionUtil`, `CompactionPlanStrategy`, `CompactOperator`, and `CompactionCommitSink` are each independent components wired together by `HoodieFlinkCompactor`.

---

## Configuration

All parameters are set via YAML configuration. See [`config/default.yaml`](config/default.yaml) for the full reference with comments.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `table.path` | Base path to the Hudi table (HDFS/S3/local) | *(required)* |
| `table.type` | Must be `MERGE_ON_READ` | `MERGE_ON_READ` |
| `compaction.trigger_strategy` | When to trigger: `NUM_COMMITS`, `TIME_ELAPSED`, `NUM_AND_TIME`, `NUM_OR_TIME` | `NUM_COMMITS` |
| `compaction.delta_commits` | Delta commits threshold | `5` |
| `compaction.delta_seconds` | Time threshold in seconds | `3600` |
| `compaction.max_memory_mb` | Max memory for spillable map during merge | `100` |
| `plan.select_strategy` | How to pick plans: `ALL`, `NUM_INSTANTS`, `INSTANTS` | `NUM_INSTANTS` |
| `plan.max_plans` | Max plans per run (for `NUM_INSTANTS`) | `1` |
| `plan.sequence` | Plan ordering: `FIFO` or `LIFO` | `FIFO` |
| `flink.parallelism` | Compaction task parallelism (`-1` = auto) | `-1` |
| `flink.schedule` | Schedule new compaction plans in this job | `false` |
| `flink.service_mode` | Run as continuous service | `false` |
| `cleaning.async_enabled` | Trigger cleaning after compaction | `false` |
| `cleaning.policy` | Retention: `KEEP_LATEST_COMMITS`, `KEEP_LATEST_FILE_VERSIONS`, `KEEP_LATEST_BY_HOURS` | `KEEP_LATEST_COMMITS` |

---

## Detailed Usage

### Workflow Steps

The compaction workflow follows five steps, each implemented as a separate module:

**Step 1 — Assess Compaction Need** (`src/compaction/assessor.py`)
Checks whether the table is MOR and whether configured trigger thresholds (commit count, time elapsed, or both) are met. Maps to `OptionsResolver.needsAsyncCompaction()` and `CompactionUtil.scheduleCompaction()` in the Hudi source.

**Step 2 — Generate Compaction Plan** (`src/compaction/planner.py`)
Selects which pending compaction plans to execute using one of three strategies: ALL (every pending plan), NUM_INSTANTS (N oldest/newest), or INSTANTS (specific instants). Maps to `CompactionPlanStrategy.select()` and `CompactionPlanStrategies.getStrategy()`.

**Step 3 — Configure Flink Compactor** (`src/compaction/executor.py`)
Builds the Flink job command with the correct CLI arguments for `HoodieFlinkCompactor`. The Flink pipeline DAG is:

```
CompactionPlanSourceFunction (p=1)
  → rebalance()
  → CompactOperator (p=N)
  → CompactionCommitSink (p=1)
```

**Step 4 — Execute Compaction** (`src/compaction/executor.py`)
Submits the Flink job. Each `CompactOperator` reads a file group's base Parquet file and delta log files, merges records, and writes a new base file. Maps to `HoodieFlinkMergeOnReadTableCompactor.compact()`.

**Step 5 — Commit and Clean** (`src/compaction/committer.py`)
The `CompactionCommitSink` buffers results from all parallel tasks. When all operations for an instant complete, it either commits (making new base files visible) or rolls back (on any failure). Optionally triggers async cleaning. Maps to `CompactCommitHandler.commitIfNecessary()`.

### Advanced Options

```bash
# Skip assessment and force compaction
python scripts/run_compaction.py --config config/default.yaml \
    --table-path hdfs:///user/hudi/my_table \
    --skip-assessment

# Run in verbose mode for debugging
python scripts/run_compaction.py --config config/default.yaml \
    --table-path hdfs:///user/hudi/my_table \
    --verbose

# Specify Flink and Hudi paths explicitly
python scripts/run_compaction.py --config config/default.yaml \
    --table-path hdfs:///user/hudi/my_table \
    --flink-home /opt/flink-1.18.0 \
    --hudi-bundle-jar /opt/hudi/hudi-flink1.18-bundle-1.0.0.jar \
    --delta-commits 20
```

### Environment Variables

| Variable | Description |
|----------|-------------|
| `FLINK_HOME` | Path to the Flink installation directory |
| `HUDI_FLINK_BUNDLE` | Path to the Hudi Flink bundle JAR |

---

## Development

### Running Tests

```bash
pip install pytest
pytest tests/ -v
```

### Code Style

The project uses standard Python conventions with type hints on all function signatures.

---

## References

- [Apache Hudi Compaction Documentation](https://hudi.apache.org/docs/compaction)
- [Apache Hudi Source Repository](https://github.com/apache/hudi)
- [Hudi Table Services Overview](https://hudi.apache.org/docs/hoodie_cleaner)
- Key source files in Apache Hudi:
  - `HoodieFlinkCompactor.java` — Flink compaction entry point
  - `CompactionPlanStrategy.java` — Plan selection interface
  - `CompactOperator.java` — Per-file-group merge operator
  - `CompactionCommitSink.java` — Commit aggregation sink
  - `CompactionUtil.java` — Scheduling and rollback utilities

---

## License

This project is provided for educational and reference purposes. Apache Hudi is licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
