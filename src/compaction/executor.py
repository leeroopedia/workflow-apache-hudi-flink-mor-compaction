"""
Steps 3 & 4: Configure Flink Compactor and Execute Compaction

Builds and submits the Flink compaction job. This mirrors the logic in:
  - HoodieFlinkCompactor.main / AsyncCompactionService.compact
    (sink/compact/HoodieFlinkCompactor.java:L75-117, L264-364)
  - CompactOperator.processElement
    (sink/compact/CompactOperator.java:L121-132)
  - CompactHandler.doCompaction
    (sink/compact/handler/CompactHandler.java:L122-144)
  - HoodieFlinkMergeOnReadTableCompactor.compact
    (table/action/compact/HoodieFlinkMergeOnReadTableCompactor.java:L69-85)

The Flink job pipeline is:
  CompactionPlanSourceFunction → rebalance → CompactOperator → CompactionCommitSink
"""

from __future__ import annotations

import logging
import subprocess
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional

from src.config.compaction_config import CompactionConfig
from src.compaction.planner import CompactionPlan

logger = logging.getLogger(__name__)

# Default Hudi Flink bundle JAR name pattern
HUDI_FLINK_BUNDLE_PATTERN = "hudi-flink*-bundle*.jar"


@dataclass
class ExecutionResult:
    """Result of a compaction execution attempt.

    Attributes:
        success: Whether the Flink job completed successfully.
        instant_times: The compaction instant times that were processed.
        flink_job_id: The Flink job ID (if available).
        return_code: Process return code.
        output: Combined stdout/stderr from the Flink job.
    """

    success: bool
    instant_times: List[str]
    flink_job_id: Optional[str] = None
    return_code: int = 0
    output: str = ""


class CompactionExecutor:
    """Configures and executes the Flink compaction job.

    This covers Steps 3 (Configure Flink Compactor) and 4 (Execute Compaction)
    of the workflow. In the Hudi source, these are handled by:

    **Step 3 — Configuration:**
    ``HoodieFlinkCompactor`` parses ``FlinkCompactionConfig`` from CLI args,
    initializes the Flink ``StreamExecutionEnvironment``, and wires the
    compaction pipeline (source → compact operator → commit sink).

    **Step 4 — Execution:**
    The pipeline distributes ``CompactionPlanEvent`` objects across parallel
    ``CompactOperator`` tasks via ``rebalance()``. Each operator:
      1. Creates a ``HoodieFlinkMergeOnReadTableCompactor``
      2. Reads the base Parquet file and delta log files for the file group
      3. Merges records using the configured merge strategy
      4. Writes a new base Parquet file
      5. Emits a ``CompactionCommitEvent`` with write statuses

    The ``CompactionCommitSink`` (parallelism=1) collects all events and
    commits once all operations for an instant are complete.

    Args:
        config: The compaction configuration.
        flink_home: Path to the Flink installation directory.
        hudi_bundle_jar: Path to the Hudi Flink bundle JAR.
    """

    def __init__(
        self,
        config: CompactionConfig,
        flink_home: Optional[str] = None,
        hudi_bundle_jar: Optional[str] = None,
    ) -> None:
        self._config = config
        self._flink_home = flink_home
        self._hudi_bundle_jar = hudi_bundle_jar

    def _resolve_flink_home(self) -> str:
        """Resolve the Flink installation directory."""
        if self._flink_home:
            return self._flink_home

        # Check FLINK_HOME environment variable
        import os
        flink_home = os.environ.get("FLINK_HOME", "")
        if flink_home and Path(flink_home).is_dir():
            return flink_home

        # Check PATH for flink binary
        flink_bin = shutil.which("flink")
        if flink_bin:
            return str(Path(flink_bin).parent.parent)

        raise EnvironmentError(
            "Cannot find Flink installation. Set FLINK_HOME or --flink-home, "
            "or ensure 'flink' is on your PATH."
        )

    def _resolve_hudi_jar(self) -> str:
        """Resolve the Hudi Flink bundle JAR path."""
        if self._hudi_bundle_jar:
            return self._hudi_bundle_jar

        import os
        jar = os.environ.get("HUDI_FLINK_BUNDLE", "")
        if jar and Path(jar).is_file():
            return jar

        raise EnvironmentError(
            "Cannot find Hudi Flink bundle JAR. Set HUDI_FLINK_BUNDLE or "
            "pass --hudi-bundle-jar."
        )

    def build_command(self) -> List[str]:
        """Build the flink run command for the compaction job.

        Returns:
            The complete command as a list of strings ready for subprocess.

        Raises:
            EnvironmentError: If Flink or Hudi JAR cannot be found.
        """
        flink_home = self._resolve_flink_home()
        hudi_jar = self._resolve_hudi_jar()
        flink_bin = str(Path(flink_home) / "bin" / "flink")

        cmd = [
            flink_bin, "run",
            "-c", "org.apache.hudi.sink.compact.HoodieFlinkCompactor",
            hudi_jar,
        ]
        cmd.extend(self._config.to_flink_args())

        return cmd

    def execute(self, dry_run: bool = False) -> ExecutionResult:
        """Execute the compaction job.

        Args:
            dry_run: If True, log the command without executing.

        Returns:
            An ExecutionResult with the outcome.
        """
        try:
            cmd = self.build_command()
        except EnvironmentError as e:
            logger.error("Failed to build compaction command: %s", e)
            return ExecutionResult(
                success=False,
                instant_times=[],
                output=str(e),
                return_code=1,
            )

        cmd_str = " ".join(cmd)
        logger.info("Compaction command: %s", cmd_str)

        if dry_run:
            logger.info("Dry run — skipping execution")
            return ExecutionResult(
                success=True,
                instant_times=[],
                output=f"[dry-run] {cmd_str}",
            )

        try:
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=self._config.max_processing_time_ms / 1000
                if self._config.max_processing_time_ms > 0
                else None,
            )
            success = result.returncode == 0
            output = result.stdout + result.stderr

            if success:
                logger.info("Compaction job completed successfully")
            else:
                logger.error(
                    "Compaction job failed with return code %d: %s",
                    result.returncode, output[-500:] if len(output) > 500 else output,
                )

            return ExecutionResult(
                success=success,
                instant_times=[],
                return_code=result.returncode,
                output=output,
            )

        except subprocess.TimeoutExpired:
            logger.error("Compaction job timed out")
            return ExecutionResult(
                success=False,
                instant_times=[],
                return_code=-1,
                output="Job timed out",
            )
        except FileNotFoundError as e:
            logger.error("Flink binary not found: %s", e)
            return ExecutionResult(
                success=False,
                instant_times=[],
                return_code=-1,
                output=str(e),
            )

    def describe_pipeline(self) -> str:
        """Return a human-readable description of the Flink pipeline.

        This describes the DAG that ``HoodieFlinkCompactor`` builds:
          Source → rebalance → CompactOperator → CommitSink
        """
        parallelism = self._config.parallelism
        p_str = "auto" if parallelism <= 0 else str(parallelism)

        return (
            "Flink Compaction Pipeline:\n"
            "  ┌─────────────────────────────────────────┐\n"
            "  │ CompactionPlanSourceFunction (p=1)       │\n"
            "  │ Reads compaction plan, emits per-op      │\n"
            "  │ CompactionPlanEvent objects               │\n"
            "  └──────────────────┬──────────────────────┘\n"
            "                     │ rebalance()\n"
            "  ┌──────────────────▼──────────────────────┐\n"
            f"  │ CompactOperator (p={p_str})              │\n"
            "  │ Merges base Parquet + delta log files    │\n"
            "  │ Writes new base Parquet files            │\n"
            "  │ Emits CompactionCommitEvent              │\n"
            "  └──────────────────┬──────────────────────┘\n"
            "                     │\n"
            "  ┌──────────────────▼──────────────────────┐\n"
            "  │ CompactionCommitSink (p=1)               │\n"
            "  │ Buffers events, commits when all ops     │\n"
            "  │ for an instant are collected              │\n"
            "  └─────────────────────────────────────────┘\n"
        )
