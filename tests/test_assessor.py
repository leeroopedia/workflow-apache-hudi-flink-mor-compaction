"""Tests for the compaction assessment logic."""

from src.config.compaction_config import CompactionConfig
from src.compaction.assessor import CompactionAssessor


class TestCompactionAssessor:
    def test_not_mor_table(self):
        config = CompactionConfig(
            table_path="/data/table",
            table_type="COPY_ON_WRITE",
        )
        assessor = CompactionAssessor(config)
        result = assessor.assess(delta_commits_since_last=100)
        assert result.needs_compaction is False
        assert "COPY_ON_WRITE" in result.reason

    def test_num_commits_triggered(self):
        config = CompactionConfig(
            table_path="/data/table",
            trigger_strategy="NUM_COMMITS",
            delta_commits=5,
        )
        assessor = CompactionAssessor(config)
        result = assessor.assess(delta_commits_since_last=5)
        assert result.needs_compaction is True

    def test_num_commits_not_triggered(self):
        config = CompactionConfig(
            table_path="/data/table",
            trigger_strategy="NUM_COMMITS",
            delta_commits=5,
        )
        assessor = CompactionAssessor(config)
        result = assessor.assess(delta_commits_since_last=3)
        assert result.needs_compaction is False

    def test_time_elapsed_triggered(self):
        config = CompactionConfig(
            table_path="/data/table",
            trigger_strategy="TIME_ELAPSED",
            delta_seconds=3600,
        )
        assessor = CompactionAssessor(config)
        result = assessor.assess(seconds_since_last=3601)
        assert result.needs_compaction is True

    def test_time_elapsed_not_triggered(self):
        config = CompactionConfig(
            table_path="/data/table",
            trigger_strategy="TIME_ELAPSED",
            delta_seconds=3600,
        )
        assessor = CompactionAssessor(config)
        result = assessor.assess(seconds_since_last=1800)
        assert result.needs_compaction is False

    def test_num_and_time_both_met(self):
        config = CompactionConfig(
            table_path="/data/table",
            trigger_strategy="NUM_AND_TIME",
            delta_commits=5,
            delta_seconds=3600,
        )
        assessor = CompactionAssessor(config)
        result = assessor.assess(delta_commits_since_last=6, seconds_since_last=3700)
        assert result.needs_compaction is True

    def test_num_and_time_only_one_met(self):
        config = CompactionConfig(
            table_path="/data/table",
            trigger_strategy="NUM_AND_TIME",
            delta_commits=5,
            delta_seconds=3600,
        )
        assessor = CompactionAssessor(config)
        result = assessor.assess(delta_commits_since_last=6, seconds_since_last=100)
        assert result.needs_compaction is False

    def test_num_or_time_one_met(self):
        config = CompactionConfig(
            table_path="/data/table",
            trigger_strategy="NUM_OR_TIME",
            delta_commits=5,
            delta_seconds=3600,
        )
        assessor = CompactionAssessor(config)
        result = assessor.assess(delta_commits_since_last=6, seconds_since_last=100)
        assert result.needs_compaction is True

    def test_num_or_time_neither_met(self):
        config = CompactionConfig(
            table_path="/data/table",
            trigger_strategy="NUM_OR_TIME",
            delta_commits=5,
            delta_seconds=3600,
        )
        assessor = CompactionAssessor(config)
        result = assessor.assess(delta_commits_since_last=2, seconds_since_last=100)
        assert result.needs_compaction is False
