"""
Configuration model for the Flink MOR compaction workflow.

Maps to FlinkCompactionConfig from the Hudi source, providing a Python-side
configuration object that generates the correct CLI arguments for the
HoodieFlinkCompactor Java entry point.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

logger = logging.getLogger(__name__)

# Valid values for enum-like configuration fields
VALID_TRIGGER_STRATEGIES = {"NUM_COMMITS", "TIME_ELAPSED", "NUM_AND_TIME", "NUM_OR_TIME"}
VALID_PLAN_SELECT_STRATEGIES = {"ALL", "NUM_INSTANTS", "INSTANTS"}
VALID_CLEAN_POLICIES = {"KEEP_LATEST_COMMITS", "KEEP_LATEST_FILE_VERSIONS", "KEEP_LATEST_BY_HOURS"}
VALID_SEQUENCES = {"FIFO", "LIFO"}


@dataclass
class CompactionConfig:
    """Full configuration for a Flink MOR compaction run.

    Attributes:
        table_path: Base path for the Hudi table (HDFS/S3/local).
        table_type: Hudi table type. Must be MERGE_ON_READ for compaction.
        trigger_strategy: When to trigger compaction.
        delta_commits: Number of delta commits before triggering.
        delta_seconds: Seconds before triggering (time-based strategies).
        max_memory_mb: Max memory in MB for the spillable map during merge.
        target_io_kb: Target I/O budget in KB per compaction run.
        plan_select_strategy: How to select pending compaction plans.
        max_plans: Max plans to execute per run (NUM_INSTANTS strategy).
        plan_instants: Specific instant times to compact (INSTANTS strategy).
        sequence: Execution order for plans (FIFO or LIFO).
        parallelism: Flink task parallelism (-1 for auto).
        schedule: Whether to schedule new compaction plans.
        service_mode: Whether to run in continuous service mode.
        min_interval_seconds: Min interval between compaction runs in service mode.
        clean_async_enabled: Enable async cleaning after compaction.
        clean_policy: Cleaning retention policy.
        clean_retain_commits: Number of commits to retain.
        clean_retain_file_versions: File versions to retain per file group.
        clean_retain_hours: Hours of commits to retain.
        archive_min_commits: Min commits before archiving.
        archive_max_commits: Max commits before archiving.
        retry_attempts: Number of retry attempts (single-run mode).
        retry_last_failed: Whether to retry the last failed compaction.
        max_processing_time_ms: Max processing time before timeout (0=no limit).
    """

    # Table settings
    table_path: str = ""
    table_type: str = "MERGE_ON_READ"

    # Compaction trigger
    trigger_strategy: str = "NUM_COMMITS"
    delta_commits: int = 5
    delta_seconds: int = 3600
    max_memory_mb: int = 100
    target_io_kb: int = 512000

    # Plan selection
    plan_select_strategy: str = "NUM_INSTANTS"
    max_plans: int = 1
    plan_instants: Optional[str] = None
    sequence: str = "FIFO"

    # Flink execution
    parallelism: int = -1
    schedule: bool = False
    service_mode: bool = False
    min_interval_seconds: int = 600

    # Cleaning
    clean_async_enabled: bool = False
    clean_policy: str = "KEEP_LATEST_COMMITS"
    clean_retain_commits: int = 10
    clean_retain_file_versions: int = 5
    clean_retain_hours: int = 24

    # Archival
    archive_min_commits: int = 20
    archive_max_commits: int = 30

    # Retry
    retry_attempts: int = 0
    retry_last_failed: bool = False
    max_processing_time_ms: int = 0

    def validate(self) -> List[str]:
        """Validate the configuration and return a list of errors (empty if valid)."""
        errors: List[str] = []

        if not self.table_path:
            errors.append("table_path is required")

        if self.table_type != "MERGE_ON_READ":
            errors.append(
                f"table_type must be MERGE_ON_READ for compaction, got '{self.table_type}'"
            )

        if self.trigger_strategy not in VALID_TRIGGER_STRATEGIES:
            errors.append(
                f"trigger_strategy must be one of {VALID_TRIGGER_STRATEGIES}, "
                f"got '{self.trigger_strategy}'"
            )

        if self.plan_select_strategy not in VALID_PLAN_SELECT_STRATEGIES:
            errors.append(
                f"plan_select_strategy must be one of {VALID_PLAN_SELECT_STRATEGIES}, "
                f"got '{self.plan_select_strategy}'"
            )

        if self.plan_select_strategy == "INSTANTS" and not self.plan_instants:
            errors.append(
                "plan_instants is required when plan_select_strategy is INSTANTS"
            )

        if self.clean_policy not in VALID_CLEAN_POLICIES:
            errors.append(
                f"clean_policy must be one of {VALID_CLEAN_POLICIES}, "
                f"got '{self.clean_policy}'"
            )

        if self.sequence not in VALID_SEQUENCES:
            errors.append(
                f"sequence must be one of {VALID_SEQUENCES}, got '{self.sequence}'"
            )

        if self.delta_commits < 1:
            errors.append("delta_commits must be >= 1")

        if self.max_memory_mb < 1:
            errors.append("max_memory_mb must be >= 1")

        if self.retry_last_failed and self.max_processing_time_ms <= 0:
            errors.append(
                "max_processing_time_ms must be > 0 when retry_last_failed is enabled"
            )

        return errors

    def to_flink_args(self) -> List[str]:
        """Convert the configuration to CLI arguments for HoodieFlinkCompactor.

        Returns:
            List of CLI argument strings in the format expected by the
            HoodieFlinkCompactor Java entry point.
        """
        args = [
            "--path", self.table_path,
            "--compaction-trigger-strategy", self.trigger_strategy.lower(),
            "--compaction-delta-commits", str(self.delta_commits),
            "--compaction-delta-seconds", str(self.delta_seconds),
            "--compaction-max-memory", str(self.max_memory_mb),
            "--compaction-target-io", str(self.target_io_kb),
            "--compaction-plan-select-strategy", self.plan_select_strategy.lower(),
            "--max-num-compaction-plans", str(self.max_plans),
            "--seq", self.sequence,
            "--compaction-tasks", str(self.parallelism),
            "--clean-async-enabled", str(self.clean_async_enabled).lower(),
            "--clean-policy", self.clean_policy,
            "--clean-retain-commits", str(self.clean_retain_commits),
            "--clean-retain-file-versions", str(self.clean_retain_file_versions),
            "--clean-retain-hours", str(self.clean_retain_hours),
            "--archive-min-commits", str(self.archive_min_commits),
            "--archive-max-commits", str(self.archive_max_commits),
            "--retry", str(self.retry_attempts),
        ]

        if self.schedule:
            args.append("--schedule")

        if self.service_mode:
            args.extend(["--service", "--min-compaction-interval-seconds",
                          str(self.min_interval_seconds)])

        if self.plan_instants:
            args.extend(["--compaction-plan-instant", self.plan_instants])

        if self.retry_last_failed:
            args.extend([
                "--retry-last-failed-compaction-job",
                "--max-processing-time-ms", str(self.max_processing_time_ms),
            ])

        return args

    @classmethod
    def from_yaml(cls, path: str) -> "CompactionConfig":
        """Load configuration from a YAML file.

        Args:
            path: Path to the YAML configuration file.

        Returns:
            A CompactionConfig instance populated from the file.

        Raises:
            FileNotFoundError: If the config file does not exist.
            yaml.YAMLError: If the file is not valid YAML.
        """
        config_path = Path(path)
        if not config_path.exists():
            raise FileNotFoundError(f"Configuration file not found: {path}")

        with open(config_path) as f:
            raw: Dict[str, Any] = yaml.safe_load(f)

        table_cfg = raw.get("table", {})
        compaction_cfg = raw.get("compaction", {})
        plan_cfg = raw.get("plan", {})
        flink_cfg = raw.get("flink", {})
        clean_cfg = raw.get("cleaning", {})
        archive_cfg = raw.get("archive", {})
        retry_cfg = raw.get("retry", {})

        return cls(
            table_path=table_cfg.get("path", ""),
            table_type=table_cfg.get("type", "MERGE_ON_READ"),
            trigger_strategy=compaction_cfg.get("trigger_strategy", "NUM_COMMITS"),
            delta_commits=compaction_cfg.get("delta_commits", 5),
            delta_seconds=compaction_cfg.get("delta_seconds", 3600),
            max_memory_mb=compaction_cfg.get("max_memory_mb", 100),
            target_io_kb=compaction_cfg.get("target_io_kb", 512000),
            plan_select_strategy=plan_cfg.get("select_strategy", "NUM_INSTANTS"),
            max_plans=plan_cfg.get("max_plans", 1),
            plan_instants=plan_cfg.get("instants"),
            sequence=plan_cfg.get("sequence", "FIFO"),
            parallelism=flink_cfg.get("parallelism", -1),
            schedule=flink_cfg.get("schedule", False),
            service_mode=flink_cfg.get("service_mode", False),
            min_interval_seconds=flink_cfg.get("min_interval_seconds", 600),
            clean_async_enabled=clean_cfg.get("async_enabled", False),
            clean_policy=clean_cfg.get("policy", "KEEP_LATEST_COMMITS"),
            clean_retain_commits=clean_cfg.get("retain_commits", 10),
            clean_retain_file_versions=clean_cfg.get("retain_file_versions", 5),
            clean_retain_hours=clean_cfg.get("retain_hours", 24),
            archive_min_commits=archive_cfg.get("min_commits", 20),
            archive_max_commits=archive_cfg.get("max_commits", 30),
            retry_attempts=retry_cfg.get("max_attempts", 0),
            retry_last_failed=retry_cfg.get("retry_last_failed", False),
            max_processing_time_ms=retry_cfg.get("max_processing_time_ms", 0),
        )
