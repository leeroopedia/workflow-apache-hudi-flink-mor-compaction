#!/usr/bin/env python3
"""
Validate a compaction configuration file.

Loads the YAML config, validates all fields, and prints the resulting
Flink CLI arguments that would be passed to HoodieFlinkCompactor.

Usage:
    python scripts/validate_config.py --config config/default.yaml
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config.compaction_config import CompactionConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config", "-c",
        required=True,
        help="Path to the YAML configuration file",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    try:
        config = CompactionConfig.from_yaml(args.config)
    except FileNotFoundError as e:
        print(f"Error: {e}")
        return 1

    errors = config.validate()
    if errors:
        print("Configuration INVALID:")
        for err in errors:
            print(f"  - {err}")
        return 1

    print("Configuration VALID")
    print()
    print("Resolved settings:")
    print(f"  Table path:           {config.table_path}")
    print(f"  Table type:           {config.table_type}")
    print(f"  Trigger strategy:     {config.trigger_strategy}")
    print(f"  Delta commits:        {config.delta_commits}")
    print(f"  Delta seconds:        {config.delta_seconds}")
    print(f"  Plan select strategy: {config.plan_select_strategy}")
    print(f"  Max plans:            {config.max_plans}")
    print(f"  Sequence:             {config.sequence}")
    print(f"  Parallelism:          {config.parallelism}")
    print(f"  Schedule:             {config.schedule}")
    print(f"  Service mode:         {config.service_mode}")
    print(f"  Clean async:          {config.clean_async_enabled}")
    print(f"  Clean policy:         {config.clean_policy}")
    print()
    print("Flink CLI arguments:")
    print("  " + " \\\n    ".join(config.to_flink_args()))
    print()

    return 0


if __name__ == "__main__":
    sys.exit(main())
