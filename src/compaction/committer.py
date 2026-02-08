"""
Step 5: Commit and Clean

Describes the commit and cleaning phase that follows compaction execution.
This mirrors the logic in:
  - CompactionCommitSink.invoke (sink/compact/CompactionCommitSink.java:L79-93)
  - CompactCommitHandler.commitIfNecessary (sink/compact/handler/CompactCommitHandler.java:L105-141)
  - CompactCommitHandler.doCommit (L157-186)
  - CompactCommitHandler.completeCompaction (L210-219)

The commit phase:
  1. Buffers CompactionCommitEvent objects from all parallel CompactOperator tasks
  2. Checks if all operations for an instant have reported in
  3. If any operation failed → rolls back the entire instant
  4. If all succeeded → commits the compaction, making new base files visible
  5. Optionally triggers async cleaning to remove old files
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional

from src.config.compaction_config import CompactionConfig

logger = logging.getLogger(__name__)


class CommitStatus(Enum):
    """Status of a compaction commit."""
    PENDING = "pending"
    COMMITTED = "committed"
    ROLLED_BACK = "rolled_back"
    FAILED = "failed"


@dataclass
class WriteStatus:
    """Status of a single file write operation.

    Corresponds to ``org.apache.hudi.client.WriteStatus`` in the Hudi source.

    Attributes:
        file_id: The file group ID that was written.
        partition_path: Partition of the file.
        total_records: Number of records written.
        total_error_records: Number of records that failed to write.
        file_path: Path to the newly written file.
    """

    file_id: str
    partition_path: str
    total_records: int = 0
    total_error_records: int = 0
    file_path: str = ""

    @property
    def has_errors(self) -> bool:
        return self.total_error_records > 0


@dataclass
class CompactionCommitEvent:
    """Event emitted by each CompactOperator task after compacting a file group.

    Corresponds to ``CompactionCommitEvent`` in the Hudi Flink source.

    Attributes:
        instant_time: The compaction instant time.
        file_id: The file group ID that was compacted.
        write_statuses: Write results (None if the operation failed).
        task_id: The Flink task ID that performed the compaction.
        is_log_compaction: Whether this was a log compaction.
    """

    instant_time: str
    file_id: str
    write_statuses: Optional[List[WriteStatus]] = None
    task_id: int = 0
    is_log_compaction: bool = False

    @property
    def is_failed(self) -> bool:
        return self.write_statuses is None


@dataclass
class CommitResult:
    """Result of the commit phase.

    Attributes:
        instant_time: The compaction instant that was committed/rolled back.
        status: Final status of the commit.
        total_records_written: Total records across all write statuses.
        total_errors: Total error records across all write statuses.
        files_committed: Number of file groups committed.
        cleaning_triggered: Whether async cleaning was triggered.
        message: Human-readable result message.
    """

    instant_time: str
    status: CommitStatus
    total_records_written: int = 0
    total_errors: int = 0
    files_committed: int = 0
    cleaning_triggered: bool = False
    message: str = ""


class CompactionCommitter:
    """Buffers compaction events and commits when all operations complete.

    This mirrors the ``CompactCommitHandler`` which:
      1. Maintains a buffer: ``Map<instant, Map<fileId, event>>``
      2. On each event, checks if ``events.size() == plan.operations.size()``
      3. If ready and no failures: aggregates write statuses and calls
         ``writeClient.completeCompaction(metadata, table, instant)``
      4. If any failure: calls ``rollbackCompaction(instant)``
      5. After successful commit: optionally triggers ``writeClient.clean()``

    Args:
        config: The compaction configuration.
    """

    def __init__(self, config: CompactionConfig) -> None:
        self._config = config
        # Buffer: instant_time → file_id → event
        self._buffer: Dict[str, Dict[str, CompactionCommitEvent]] = {}

    def buffer_event(self, event: CompactionCommitEvent) -> None:
        """Buffer a compaction commit event.

        Args:
            event: The event from a CompactOperator task.
        """
        instant_events = self._buffer.setdefault(event.instant_time, {})
        instant_events[event.file_id] = event
        logger.debug(
            "Buffered event for instant=%s, file_id=%s (total=%d)",
            event.instant_time, event.file_id, len(instant_events),
        )

    def is_ready(self, instant_time: str, expected_operations: int) -> bool:
        """Check if all operations for an instant have reported in.

        Args:
            instant_time: The compaction instant to check.
            expected_operations: Number of operations in the compaction plan.

        Returns:
            True if the number of buffered events matches the expected count.
        """
        buffered = len(self._buffer.get(instant_time, {}))
        return buffered >= expected_operations

    def commit(self, instant_time: str) -> CommitResult:
        """Attempt to commit a compaction instant.

        Checks all buffered events for the instant. If any failed, the entire
        instant is rolled back. Otherwise, write statuses are aggregated and
        the compaction is committed.

        Args:
            instant_time: The instant time to commit.

        Returns:
            A CommitResult with the outcome.
        """
        events = self._buffer.get(instant_time, {})
        if not events:
            return CommitResult(
                instant_time=instant_time,
                status=CommitStatus.FAILED,
                message="No events buffered for this instant",
            )

        # Check for failures
        failed_events = [e for e in events.values() if e.is_failed]
        if failed_events:
            logger.warning(
                "Compaction instant %s has %d failed operations, rolling back",
                instant_time, len(failed_events),
            )
            self._buffer.pop(instant_time, None)
            return CommitResult(
                instant_time=instant_time,
                status=CommitStatus.ROLLED_BACK,
                message=f"{len(failed_events)} operations failed, rolled back",
            )

        # Aggregate write statuses
        total_records = 0
        total_errors = 0
        all_statuses: List[WriteStatus] = []
        for event in events.values():
            if event.write_statuses:
                all_statuses.extend(event.write_statuses)
                for ws in event.write_statuses:
                    total_records += ws.total_records
                    total_errors += ws.total_error_records

        # Check for error records
        if total_errors > 0:
            logger.warning(
                "Compaction instant %s has %d error records, rolling back",
                instant_time, total_errors,
            )
            self._buffer.pop(instant_time, None)
            return CommitResult(
                instant_time=instant_time,
                status=CommitStatus.ROLLED_BACK,
                total_records_written=total_records,
                total_errors=total_errors,
                message=f"{total_errors} error records found, rolled back",
            )

        # Commit
        cleaning_triggered = self._config.clean_async_enabled
        if cleaning_triggered:
            logger.info(
                "Async cleaning enabled — will be triggered after commit "
                "(policy=%s, retain_commits=%d)",
                self._config.clean_policy, self._config.clean_retain_commits,
            )

        self._buffer.pop(instant_time, None)

        logger.info(
            "Committed compaction instant %s: %d files, %d records",
            instant_time, len(events), total_records,
        )

        return CommitResult(
            instant_time=instant_time,
            status=CommitStatus.COMMITTED,
            total_records_written=total_records,
            total_errors=0,
            files_committed=len(events),
            cleaning_triggered=cleaning_triggered,
            message=(
                f"Compaction committed: {len(events)} file groups, "
                f"{total_records} records"
            ),
        )
