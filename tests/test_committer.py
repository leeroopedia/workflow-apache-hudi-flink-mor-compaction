"""Tests for the compaction commit logic."""

from src.config.compaction_config import CompactionConfig
from src.compaction.committer import (
    CommitStatus,
    CompactionCommitEvent,
    CompactionCommitter,
    WriteStatus,
)


def _make_event(
    instant: str,
    file_id: str,
    records: int = 100,
    errors: int = 0,
    failed: bool = False,
) -> CompactionCommitEvent:
    """Create a test CompactionCommitEvent."""
    if failed:
        return CompactionCommitEvent(
            instant_time=instant,
            file_id=file_id,
            write_statuses=None,
        )
    return CompactionCommitEvent(
        instant_time=instant,
        file_id=file_id,
        write_statuses=[
            WriteStatus(
                file_id=file_id,
                partition_path="dt=2024-01-01",
                total_records=records,
                total_error_records=errors,
            )
        ],
    )


class TestCompactionCommitter:
    def test_commit_success(self):
        config = CompactionConfig(table_path="/data/table")
        committer = CompactionCommitter(config)

        committer.buffer_event(_make_event("inst1", "fg-0", records=50))
        committer.buffer_event(_make_event("inst1", "fg-1", records=30))

        assert committer.is_ready("inst1", expected_operations=2)
        result = committer.commit("inst1")
        assert result.status == CommitStatus.COMMITTED
        assert result.total_records_written == 80
        assert result.files_committed == 2

    def test_commit_rollback_on_failure(self):
        config = CompactionConfig(table_path="/data/table")
        committer = CompactionCommitter(config)

        committer.buffer_event(_make_event("inst1", "fg-0", records=50))
        committer.buffer_event(_make_event("inst1", "fg-1", failed=True))

        assert committer.is_ready("inst1", expected_operations=2)
        result = committer.commit("inst1")
        assert result.status == CommitStatus.ROLLED_BACK
        assert "failed" in result.message.lower()

    def test_commit_rollback_on_errors(self):
        config = CompactionConfig(table_path="/data/table")
        committer = CompactionCommitter(config)

        committer.buffer_event(_make_event("inst1", "fg-0", records=50, errors=5))

        result = committer.commit("inst1")
        assert result.status == CommitStatus.ROLLED_BACK
        assert result.total_errors == 5

    def test_not_ready_until_all_events(self):
        config = CompactionConfig(table_path="/data/table")
        committer = CompactionCommitter(config)

        committer.buffer_event(_make_event("inst1", "fg-0"))
        assert not committer.is_ready("inst1", expected_operations=3)

    def test_commit_no_events(self):
        config = CompactionConfig(table_path="/data/table")
        committer = CompactionCommitter(config)

        result = committer.commit("inst1")
        assert result.status == CommitStatus.FAILED

    def test_cleaning_triggered(self):
        config = CompactionConfig(
            table_path="/data/table",
            clean_async_enabled=True,
            clean_policy="KEEP_LATEST_COMMITS",
        )
        committer = CompactionCommitter(config)

        committer.buffer_event(_make_event("inst1", "fg-0"))
        result = committer.commit("inst1")
        assert result.status == CommitStatus.COMMITTED
        assert result.cleaning_triggered is True

    def test_buffer_clears_after_commit(self):
        config = CompactionConfig(table_path="/data/table")
        committer = CompactionCommitter(config)

        committer.buffer_event(_make_event("inst1", "fg-0"))
        committer.commit("inst1")

        # Buffer should be cleared
        assert not committer.is_ready("inst1", expected_operations=1)
