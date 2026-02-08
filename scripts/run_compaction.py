#!/usr/bin/env python3
"""
Run MOR compaction on a Hudi table using Apache Flink.

This is the main entry point for the compaction workflow. It orchestrates all
five steps: assessment, plan selection, Flink job configuration, execution,
and commit verification.

Usage:
    # Run with a config file
    python scripts/run_compaction.py --config config/default.yaml

    # Override the table path
    python scripts/run_compaction.py --config config/default.yaml \\
        --table-path hdfs:///user/hudi/my_table

    # Dry run (build command without executing)
    python scripts/run_compaction.py --config config/default.yaml --dry-run

    # Run with explicit Flink and Hudi paths
    python scripts/run_compaction.py --config config/default.yaml \\
        --flink-home /opt/flink \\
        --hudi-bundle-jar /opt/hudi/hudi-flink-bundle.jar
"""

import argparse
import logging
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config.compaction_config import CompactionConfig
from src.pipeline.compaction_pipeline import CompactionPipeline

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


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
    parser.add_argument(
        "--table-path",
        help="Override the Hudi table path from config",
    )
    parser.add_argument(
        "--flink-home",
        help="Path to Flink installation (overrides FLINK_HOME)",
    )
    parser.add_argument(
        "--hudi-bundle-jar",
        help="Path to Hudi Flink bundle JAR (overrides HUDI_FLINK_BUNDLE)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build and log the Flink command without executing",
    )
    parser.add_argument(
        "--delta-commits",
        type=int,
        default=0,
        help="Number of delta commits since last compaction (for assessment)",
    )
    parser.add_argument(
        "--seconds-since-last",
        type=int,
        default=0,
        help="Seconds since last compaction (for assessment)",
    )
    parser.add_argument(
        "--skip-assessment",
        action="store_true",
        help="Skip the assessment step and proceed directly to execution",
    )
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help="Enable debug logging",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    # Load configuration
    logger.info("Loading configuration from %s", args.config)
    config = CompactionConfig.from_yaml(args.config)

    # Apply CLI overrides
    if args.table_path:
        config.table_path = args.table_path

    # Validate
    errors = config.validate()
    if errors:
        for err in errors:
            logger.error("Config error: %s", err)
        return 1

    logger.info("Table path: %s", config.table_path)
    logger.info("Trigger strategy: %s", config.trigger_strategy)
    logger.info("Plan select strategy: %s", config.plan_select_strategy)

    # Run pipeline
    pipeline = CompactionPipeline(
        config=config,
        flink_home=args.flink_home,
        hudi_bundle_jar=args.hudi_bundle_jar,
    )

    # If skipping assessment, set high values to force compaction
    delta_commits = args.delta_commits
    seconds = args.seconds_since_last
    if args.skip_assessment:
        delta_commits = 999999
        seconds = 999999

    result = pipeline.run(
        delta_commits_since_last=delta_commits,
        seconds_since_last=seconds,
        dry_run=args.dry_run,
    )

    # Print summary
    print()
    print(result.summary)
    print()

    return 0 if result.success else 1


if __name__ == "__main__":
    sys.exit(main())
