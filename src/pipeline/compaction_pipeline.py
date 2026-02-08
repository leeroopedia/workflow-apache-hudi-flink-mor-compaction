"""
End-to-end compaction pipeline orchestrator.

Ties together all five workflow steps:
  1. Assess compaction need
  2. Generate compaction plan
  3. Configure Flink compactor
  4. Execute compaction
  5. Commit and clean

This provides a single entry point that runs the complete workflow in
sequence, logging progress and returning a structured result.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import List, Optional

from src.config.compaction_config import CompactionConfig
from src.compaction.assessor import AssessmentResult, CompactionAssessor
from src.compaction.planner import CompactionPlan, CompactionPlanner
from src.compaction.executor import CompactionExecutor, ExecutionResult
from src.compaction.committer import CommitResult, CommitStatus, CompactionCommitter

logger = logging.getLogger(__name__)


@dataclass
class PipelineResult:
    """Aggregate result from the full compaction pipeline.

    Attributes:
        success: Whether the entire pipeline completed successfully.
        assessment: Result from Step 1.
        selected_plans: Plans selected in Step 2.
        execution: Result from Steps 3-4.
        commits: Results from Step 5 (one per instant).
        errors: Any errors encountered during the pipeline.
    """

    success: bool = False
    assessment: Optional[AssessmentResult] = None
    selected_plans: List[CompactionPlan] = field(default_factory=list)
    execution: Optional[ExecutionResult] = None
    commits: List[CommitResult] = field(default_factory=list)
    errors: List[str] = field(default_factory=list)

    @property
    def summary(self) -> str:
        """Generate a human-readable summary of the pipeline result."""
        lines = ["Compaction Pipeline Result", "=" * 40]

        if self.assessment:
            lines.append(
                f"Assessment: needs_compaction={self.assessment.needs_compaction} "
                f"({self.assessment.reason})"
            )

        lines.append(f"Plans selected: {len(self.selected_plans)}")
        for plan in self.selected_plans:
            lines.append(
                f"  - instant={plan.instant_time}, operations={plan.num_operations}"
            )

        if self.execution:
            lines.append(f"Execution: success={self.execution.success}")

        for commit in self.commits:
            lines.append(
                f"Commit {commit.instant_time}: {commit.status.value} "
                f"({commit.message})"
            )

        if self.errors:
            lines.append("Errors:")
            for err in self.errors:
                lines.append(f"  - {err}")

        lines.append(f"Overall: {'SUCCESS' if self.success else 'FAILED'}")
        return "\n".join(lines)


class CompactionPipeline:
    """Orchestrates the full MOR compaction workflow.

    This pipeline coordinates the five steps defined in the workflow:

    1. **Assess** — Check if compaction is needed based on trigger thresholds.
    2. **Plan** — Select which pending compaction plans to execute.
    3. **Configure** — Build the Flink job command with the right parameters.
    4. **Execute** — Submit the Flink compaction job.
    5. **Commit** — Verify results and report on commit/rollback status.

    In the Hudi source, steps 3-5 happen inside a single Flink job
    (``HoodieFlinkCompactor``). This pipeline provides a Python wrapper
    that manages the lifecycle around that job.

    Args:
        config: The compaction configuration.
        flink_home: Optional path to the Flink installation.
        hudi_bundle_jar: Optional path to the Hudi Flink bundle JAR.
    """

    def __init__(
        self,
        config: CompactionConfig,
        flink_home: Optional[str] = None,
        hudi_bundle_jar: Optional[str] = None,
    ) -> None:
        self._config = config
        self._assessor = CompactionAssessor(config)
        self._planner = CompactionPlanner(config)
        self._executor = CompactionExecutor(config, flink_home, hudi_bundle_jar)
        self._committer = CompactionCommitter(config)

    def run(
        self,
        pending_plans: Optional[List[CompactionPlan]] = None,
        delta_commits_since_last: int = 0,
        seconds_since_last: int = 0,
        dry_run: bool = False,
    ) -> PipelineResult:
        """Execute the full compaction pipeline.

        Args:
            pending_plans: Pre-loaded pending compaction plans. If None and
                the assessment decides compaction is needed, the executor
                handles plan discovery internally.
            delta_commits_since_last: Delta commits since last compaction.
            seconds_since_last: Seconds since last compaction.
            dry_run: If True, build the command but do not execute.

        Returns:
            A PipelineResult summarizing the pipeline outcome.
        """
        result = PipelineResult()

        # --- Step 1: Assess compaction need ---
        logger.info("Step 1: Assessing compaction need")
        result.assessment = self._assessor.assess(
            delta_commits_since_last=delta_commits_since_last,
            seconds_since_last=seconds_since_last,
            pending_instants=len(pending_plans) if pending_plans else 0,
        )

        if not result.assessment.needs_compaction:
            logger.info("Compaction not needed, pipeline complete")
            result.success = True
            return result

        # --- Step 2: Generate/select compaction plan ---
        logger.info("Step 2: Selecting compaction plans")
        if pending_plans:
            result.selected_plans = self._planner.select_plans(pending_plans)
        else:
            logger.info(
                "No pending plans provided — the Flink compactor will "
                "discover plans from the Hudi timeline"
            )

        if pending_plans and not result.selected_plans:
            logger.info("No plans selected after filtering, pipeline complete")
            result.success = True
            return result

        if result.selected_plans:
            parallelism = self._planner.compute_parallelism(result.selected_plans)
            logger.info("Computed parallelism: %d", parallelism)

        # --- Steps 3 & 4: Configure and execute ---
        logger.info("Steps 3-4: Configuring and executing Flink compaction job")
        logger.info("\n%s", self._executor.describe_pipeline())

        result.execution = self._executor.execute(dry_run=dry_run)
        if not result.execution.success:
            result.errors.append(
                f"Flink job failed (rc={result.execution.return_code}): "
                f"{result.execution.output[:200]}"
            )
            return result

        # --- Step 5: Report commit status ---
        logger.info("Step 5: Compaction job completed")
        if dry_run:
            result.success = True
            return result

        # In production, commits happen inside the Flink job via
        # CompactionCommitSink. Here we report the job-level outcome.
        result.success = result.execution.success
        return result
