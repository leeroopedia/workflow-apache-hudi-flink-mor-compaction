"""
Step 2: Generate Compaction Plan

Selects which pending compaction instants to execute based on a configurable
plan selection strategy. This mirrors the logic in:
  - CompactionPlanStrategy.select (sink/compact/strategy/CompactionPlanStrategy.java:L29-38)
  - CompactionPlanStrategies.getStrategy (sink/compact/strategy/CompactionPlanStrategies.java:L44-73)
  - CompactionPlanHandler.collectCompactionOperations (sink/compact/handler/CompactionPlanHandler.java:L87-101)

The plan identifies file groups that need compaction (each consisting of a base
Parquet file and associated delta log files) and organizes them into operations
that can be executed in parallel.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from src.config.compaction_config import CompactionConfig

logger = logging.getLogger(__name__)


@dataclass
class CompactionOperation:
    """A single file group compaction operation.

    Corresponds to ``org.apache.hudi.common.model.CompactionOperation`` in the
    Hudi source. Each operation targets one file group (one base file plus its
    associated log files).

    Attributes:
        file_group_id: Unique identifier for the file group.
        partition_path: Partition this file group belongs to.
        base_file_path: Path to the base Parquet file (may be empty for log-only groups).
        log_file_paths: Paths to delta log files to merge.
        metrics: Optional metrics about the operation (log size, etc.).
    """

    file_group_id: str
    partition_path: str
    base_file_path: str = ""
    log_file_paths: List[str] = field(default_factory=list)
    metrics: Dict[str, float] = field(default_factory=dict)


@dataclass
class CompactionPlan:
    """A compaction plan for a specific instant.

    Corresponds to ``org.apache.hudi.avro.model.HoodieCompactionPlan`` in Hudi.
    The plan is persisted on the Hudi timeline for crash recovery and is
    atomic — it can be safely retried if the compaction job fails.

    Attributes:
        instant_time: The Hudi instant time for this compaction.
        operations: List of file group compaction operations.
        is_log_compaction: Whether this is a log compaction (vs full compaction).
    """

    instant_time: str
    operations: List[CompactionOperation] = field(default_factory=list)
    is_log_compaction: bool = False

    @property
    def num_operations(self) -> int:
        return len(self.operations)


class CompactionPlanner:
    """Selects and prepares compaction plans for execution.

    This corresponds to Step 2 of the compaction workflow. In the Hudi Flink
    implementation, plan selection is handled by:
      - ``CompactionPlanStrategies.getStrategy(config)`` to pick the selection
        strategy (ALL, NUM_INSTANTS, or INSTANTS)
      - ``CompactionPlanStrategy.select(timeline)`` to filter the pending
        compaction timeline
      - ``CompactionPlanHandler.doCollectCompactionOperations()`` to transition
        the instant from REQUESTED → INFLIGHT and emit per-operation events

    The three selection strategies are:
      - **ALL**: Execute every pending compaction plan.
      - **NUM_INSTANTS**: Execute the N oldest (FIFO) or newest (LIFO) plans.
      - **INSTANTS**: Execute only the specified instant times.

    Args:
        config: The compaction configuration.
    """

    def __init__(self, config: CompactionConfig) -> None:
        self._config = config

    def select_plans(
        self, pending_plans: List[CompactionPlan]
    ) -> List[CompactionPlan]:
        """Select which pending compaction plans to execute.

        Applies the configured plan selection strategy to filter the list of
        pending plans. Plans with no operations are skipped.

        Args:
            pending_plans: All pending compaction plans from the Hudi timeline,
                ordered by instant time.

        Returns:
            Filtered list of plans to execute.
        """
        if not pending_plans:
            logger.info("No pending compaction plans found")
            return []

        # Filter out empty plans
        valid_plans = [p for p in pending_plans if p.num_operations > 0]
        if not valid_plans:
            logger.info("All pending plans have zero operations, skipping")
            return []

        strategy = self._config.plan_select_strategy

        if strategy == "ALL":
            selected = valid_plans
            logger.info("Strategy ALL: selected all %d pending plans", len(selected))

        elif strategy == "INSTANTS":
            if not self._config.plan_instants:
                logger.warning("INSTANTS strategy selected but no instants configured")
                return []
            target_instants = {
                t.strip() for t in self._config.plan_instants.split(",")
            }
            selected = [p for p in valid_plans if p.instant_time in target_instants]
            logger.info(
                "Strategy INSTANTS: selected %d of %d plans matching %s",
                len(selected), len(valid_plans), target_instants,
            )

        elif strategy == "NUM_INSTANTS":
            # Apply sequence ordering
            ordered = valid_plans
            if self._config.sequence == "LIFO":
                ordered = list(reversed(valid_plans))

            max_plans = self._config.max_plans
            selected = ordered[:max_plans]
            logger.info(
                "Strategy NUM_INSTANTS (%s): selected %d of %d plans",
                self._config.sequence, len(selected), len(valid_plans),
            )

        else:
            logger.error("Unknown plan select strategy: %s", strategy)
            return []

        return selected

    def compute_parallelism(self, plans: List[CompactionPlan]) -> int:
        """Compute the effective compaction parallelism.

        If the configured parallelism is -1 (auto), it is set to the total
        number of operations across all plans. This mirrors the logic in
        ``HoodieFlinkCompactor.AsyncCompactionService.compact()`` where:
            ``compactionParallelism = Math.min(compactionParallelism, operations.size())``

        Args:
            plans: The selected compaction plans.

        Returns:
            The effective parallelism for compaction tasks.
        """
        total_ops = sum(p.num_operations for p in plans)
        configured = self._config.parallelism

        if configured <= 0:
            parallelism = max(total_ops, 1)
        else:
            parallelism = min(configured, total_ops) if total_ops > 0 else configured

        logger.info(
            "Compaction parallelism: %d (configured=%d, total_operations=%d)",
            parallelism, configured, total_ops,
        )
        return parallelism
