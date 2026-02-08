"""
Step 1: Assess Compaction Need

Evaluates the current state of a MOR Hudi table to determine whether
compaction is required. This mirrors the logic in:
  - OptionsResolver.needsAsyncCompaction (configuration/OptionsResolver.java:L266-268)
  - CompactionUtil.scheduleCompaction (util/CompactionUtil.java:L55-66)

Decision factors:
  - Table type must be MERGE_ON_READ
  - Compaction must be enabled in configuration
  - Trigger strategy thresholds (commit count or time elapsed) must be met
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import List, Optional

from src.config.compaction_config import CompactionConfig

logger = logging.getLogger(__name__)


@dataclass
class AssessmentResult:
    """Result of the compaction need assessment.

    Attributes:
        needs_compaction: Whether compaction should proceed.
        reason: Human-readable explanation of the decision.
        pending_instants: Number of pending compaction instants found.
        delta_commits_since_last: Number of delta commits since last compaction.
        seconds_since_last: Seconds elapsed since the last compaction.
    """

    needs_compaction: bool
    reason: str
    pending_instants: int = 0
    delta_commits_since_last: int = 0
    seconds_since_last: int = 0


class CompactionAssessor:
    """Determines whether a MOR table needs compaction.

    This corresponds to the first step in the compaction workflow. In the
    Hudi Flink implementation, this check is performed by:
      - ``OptionsResolver.needsAsyncCompaction(conf)`` which verifies the table
        is MOR and async compaction is enabled
      - ``CompactionUtil.scheduleCompaction(writeClient, deltaTimeCompaction, committed)``
        which checks trigger thresholds and schedules a plan on the timeline

    Args:
        config: The compaction configuration.
    """

    def __init__(self, config: CompactionConfig) -> None:
        self._config = config

    def assess(
        self,
        delta_commits_since_last: int = 0,
        seconds_since_last: int = 0,
        pending_instants: int = 0,
    ) -> AssessmentResult:
        """Evaluate whether compaction is needed based on current table state.

        This method applies the configured trigger strategy to decide if a new
        compaction should be initiated.

        Args:
            delta_commits_since_last: Number of delta commits since last compaction.
            seconds_since_last: Seconds elapsed since the last compaction.
            pending_instants: Number of already-pending compaction instants.

        Returns:
            An AssessmentResult indicating whether compaction should proceed.
        """
        # Table type check — mirrors OptionsResolver.isMorTable(conf)
        if self._config.table_type != "MERGE_ON_READ":
            return AssessmentResult(
                needs_compaction=False,
                reason=f"Table type is {self._config.table_type}, not MERGE_ON_READ",
            )

        strategy = self._config.trigger_strategy

        commits_met = delta_commits_since_last >= self._config.delta_commits
        time_met = seconds_since_last >= self._config.delta_seconds

        if strategy == "NUM_COMMITS":
            triggered = commits_met
            reason = (
                f"Delta commits ({delta_commits_since_last}) "
                f">= threshold ({self._config.delta_commits})"
                if triggered
                else f"Delta commits ({delta_commits_since_last}) "
                f"< threshold ({self._config.delta_commits})"
            )

        elif strategy == "TIME_ELAPSED":
            triggered = time_met
            reason = (
                f"Time elapsed ({seconds_since_last}s) "
                f">= threshold ({self._config.delta_seconds}s)"
                if triggered
                else f"Time elapsed ({seconds_since_last}s) "
                f"< threshold ({self._config.delta_seconds}s)"
            )

        elif strategy == "NUM_AND_TIME":
            triggered = commits_met and time_met
            reason = (
                f"Both thresholds met: commits={delta_commits_since_last}, "
                f"time={seconds_since_last}s"
                if triggered
                else f"Not both thresholds met: commits "
                f"({'met' if commits_met else 'not met'}), "
                f"time ({'met' if time_met else 'not met'})"
            )

        elif strategy == "NUM_OR_TIME":
            triggered = commits_met or time_met
            reason = (
                f"At least one threshold met: commits={delta_commits_since_last}, "
                f"time={seconds_since_last}s"
                if triggered
                else f"Neither threshold met: commits={delta_commits_since_last} "
                f"< {self._config.delta_commits}, "
                f"time={seconds_since_last}s < {self._config.delta_seconds}s"
            )

        else:
            triggered = False
            reason = f"Unknown trigger strategy: {strategy}"

        if triggered:
            logger.info("Compaction needed: %s", reason)
        else:
            logger.info("Compaction not needed: %s", reason)

        return AssessmentResult(
            needs_compaction=triggered,
            reason=reason,
            pending_instants=pending_instants,
            delta_commits_since_last=delta_commits_since_last,
            seconds_since_last=seconds_since_last,
        )
