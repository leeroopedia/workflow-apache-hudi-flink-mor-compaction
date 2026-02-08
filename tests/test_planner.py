"""Tests for the compaction plan selection logic."""

from src.config.compaction_config import CompactionConfig
from src.compaction.planner import CompactionOperation, CompactionPlan, CompactionPlanner


def _make_plan(instant: str, num_ops: int = 3) -> CompactionPlan:
    """Create a test compaction plan with the given number of operations."""
    ops = [
        CompactionOperation(
            file_group_id=f"fg-{i}",
            partition_path=f"dt=2024-01-0{i + 1}",
            base_file_path=f"/data/table/dt=2024-01-0{i + 1}/base_{i}.parquet",
            log_file_paths=[f"/data/table/dt=2024-01-0{i + 1}/.log_{i}_0"],
        )
        for i in range(num_ops)
    ]
    return CompactionPlan(instant_time=instant, operations=ops)


class TestCompactionPlanner:
    def test_select_all_strategy(self):
        config = CompactionConfig(
            table_path="/data/table",
            plan_select_strategy="ALL",
        )
        planner = CompactionPlanner(config)
        plans = [_make_plan("20240101120000"), _make_plan("20240101130000")]
        selected = planner.select_plans(plans)
        assert len(selected) == 2

    def test_select_num_instants_fifo(self):
        config = CompactionConfig(
            table_path="/data/table",
            plan_select_strategy="NUM_INSTANTS",
            max_plans=1,
            sequence="FIFO",
        )
        planner = CompactionPlanner(config)
        plans = [_make_plan("20240101120000"), _make_plan("20240101130000")]
        selected = planner.select_plans(plans)
        assert len(selected) == 1
        assert selected[0].instant_time == "20240101120000"

    def test_select_num_instants_lifo(self):
        config = CompactionConfig(
            table_path="/data/table",
            plan_select_strategy="NUM_INSTANTS",
            max_plans=1,
            sequence="LIFO",
        )
        planner = CompactionPlanner(config)
        plans = [_make_plan("20240101120000"), _make_plan("20240101130000")]
        selected = planner.select_plans(plans)
        assert len(selected) == 1
        assert selected[0].instant_time == "20240101130000"

    def test_select_instants_strategy(self):
        config = CompactionConfig(
            table_path="/data/table",
            plan_select_strategy="INSTANTS",
            plan_instants="20240101130000",
        )
        planner = CompactionPlanner(config)
        plans = [_make_plan("20240101120000"), _make_plan("20240101130000")]
        selected = planner.select_plans(plans)
        assert len(selected) == 1
        assert selected[0].instant_time == "20240101130000"

    def test_select_empty_plans_skipped(self):
        config = CompactionConfig(
            table_path="/data/table",
            plan_select_strategy="ALL",
        )
        planner = CompactionPlanner(config)
        empty_plan = CompactionPlan(instant_time="20240101120000", operations=[])
        selected = planner.select_plans([empty_plan])
        assert len(selected) == 0

    def test_select_no_pending_plans(self):
        config = CompactionConfig(
            table_path="/data/table",
            plan_select_strategy="ALL",
        )
        planner = CompactionPlanner(config)
        selected = planner.select_plans([])
        assert len(selected) == 0

    def test_compute_parallelism_auto(self):
        config = CompactionConfig(
            table_path="/data/table",
            parallelism=-1,
        )
        planner = CompactionPlanner(config)
        plans = [_make_plan("20240101120000", num_ops=5)]
        assert planner.compute_parallelism(plans) == 5

    def test_compute_parallelism_capped(self):
        config = CompactionConfig(
            table_path="/data/table",
            parallelism=2,
        )
        planner = CompactionPlanner(config)
        plans = [_make_plan("20240101120000", num_ops=5)]
        assert planner.compute_parallelism(plans) == 2

    def test_compute_parallelism_fewer_ops(self):
        config = CompactionConfig(
            table_path="/data/table",
            parallelism=10,
        )
        planner = CompactionPlanner(config)
        plans = [_make_plan("20240101120000", num_ops=3)]
        assert planner.compute_parallelism(plans) == 3
