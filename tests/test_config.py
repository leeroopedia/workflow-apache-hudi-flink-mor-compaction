"""Tests for compaction configuration loading and validation."""

import os
import tempfile

import pytest
import yaml

from src.config.compaction_config import CompactionConfig


def _write_yaml(data: dict) -> str:
    """Write a dict to a temporary YAML file and return its path."""
    fd, path = tempfile.mkstemp(suffix=".yaml")
    with os.fdopen(fd, "w") as f:
        yaml.dump(data, f)
    return path


class TestCompactionConfig:
    def test_from_yaml_defaults(self):
        data = {
            "table": {"path": "hdfs:///test/table", "type": "MERGE_ON_READ"},
        }
        path = _write_yaml(data)
        try:
            config = CompactionConfig.from_yaml(path)
            assert config.table_path == "hdfs:///test/table"
            assert config.table_type == "MERGE_ON_READ"
            assert config.trigger_strategy == "NUM_COMMITS"
            assert config.delta_commits == 5
            assert config.plan_select_strategy == "NUM_INSTANTS"
        finally:
            os.unlink(path)

    def test_from_yaml_full(self):
        data = {
            "table": {"path": "/data/hudi_table", "type": "MERGE_ON_READ"},
            "compaction": {
                "trigger_strategy": "TIME_ELAPSED",
                "delta_commits": 10,
                "delta_seconds": 7200,
                "max_memory_mb": 256,
            },
            "plan": {
                "select_strategy": "ALL",
                "sequence": "LIFO",
            },
            "flink": {
                "parallelism": 4,
                "service_mode": True,
                "min_interval_seconds": 300,
            },
            "cleaning": {
                "async_enabled": True,
                "policy": "KEEP_LATEST_FILE_VERSIONS",
                "retain_file_versions": 3,
            },
        }
        path = _write_yaml(data)
        try:
            config = CompactionConfig.from_yaml(path)
            assert config.trigger_strategy == "TIME_ELAPSED"
            assert config.delta_commits == 10
            assert config.delta_seconds == 7200
            assert config.max_memory_mb == 256
            assert config.plan_select_strategy == "ALL"
            assert config.sequence == "LIFO"
            assert config.parallelism == 4
            assert config.service_mode is True
            assert config.clean_async_enabled is True
            assert config.clean_policy == "KEEP_LATEST_FILE_VERSIONS"
        finally:
            os.unlink(path)

    def test_from_yaml_file_not_found(self):
        with pytest.raises(FileNotFoundError):
            CompactionConfig.from_yaml("/nonexistent/path.yaml")

    def test_validate_valid(self):
        config = CompactionConfig(table_path="/data/table")
        errors = config.validate()
        assert errors == []

    def test_validate_missing_path(self):
        config = CompactionConfig()
        errors = config.validate()
        assert any("table_path" in e for e in errors)

    def test_validate_wrong_table_type(self):
        config = CompactionConfig(
            table_path="/data/table",
            table_type="COPY_ON_WRITE",
        )
        errors = config.validate()
        assert any("MERGE_ON_READ" in e for e in errors)

    def test_validate_invalid_trigger_strategy(self):
        config = CompactionConfig(
            table_path="/data/table",
            trigger_strategy="INVALID",
        )
        errors = config.validate()
        assert any("trigger_strategy" in e for e in errors)

    def test_validate_instants_strategy_requires_instants(self):
        config = CompactionConfig(
            table_path="/data/table",
            plan_select_strategy="INSTANTS",
            plan_instants=None,
        )
        errors = config.validate()
        assert any("plan_instants" in e for e in errors)

    def test_validate_retry_requires_timeout(self):
        config = CompactionConfig(
            table_path="/data/table",
            retry_last_failed=True,
            max_processing_time_ms=0,
        )
        errors = config.validate()
        assert any("max_processing_time_ms" in e for e in errors)

    def test_to_flink_args_basic(self):
        config = CompactionConfig(
            table_path="/data/table",
            trigger_strategy="NUM_COMMITS",
            delta_commits=5,
        )
        args = config.to_flink_args()
        assert "--path" in args
        assert "/data/table" in args
        assert "--compaction-delta-commits" in args
        assert "5" in args

    def test_to_flink_args_service_mode(self):
        config = CompactionConfig(
            table_path="/data/table",
            service_mode=True,
            min_interval_seconds=120,
        )
        args = config.to_flink_args()
        assert "--service" in args
        assert "--min-compaction-interval-seconds" in args
        assert "120" in args

    def test_to_flink_args_schedule(self):
        config = CompactionConfig(
            table_path="/data/table",
            schedule=True,
        )
        args = config.to_flink_args()
        assert "--schedule" in args
