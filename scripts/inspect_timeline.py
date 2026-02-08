#!/usr/bin/env python3
"""
Inspect the Hudi table timeline for compaction status.

Lists pending, inflight, and completed compaction instants, and counts
delta commits since the last compaction. Useful for deciding whether to
trigger compaction.

Usage:
    python scripts/inspect_timeline.py --table-path /path/to/hudi/table
    python scripts/inspect_timeline.py --table-path hdfs:///user/hudi/my_table
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.utils.timeline import TimelineInspector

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
        "--table-path",
        required=True,
        help="Base path to the Hudi table",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    inspector = TimelineInspector(args.table_path)

    pending = inspector.get_pending_compaction_instants()
    inflight = inspector.get_inflight_compaction_instants()
    completed = inspector.get_completed_compaction_instants()
    delta_commits = inspector.count_delta_commits_since_last_compaction()

    print(f"\nHudi Table Timeline: {args.table_path}")
    print("=" * 60)

    print(f"\nPending compaction instants ({len(pending)}):")
    for instant in pending:
        print(f"  - {instant.instant_time}")

    print(f"\nInflight compaction instants ({len(inflight)}):")
    for instant in inflight:
        print(f"  - {instant.instant_time}")

    print(f"\nCompleted compaction instants ({len(completed)}):")
    for instant in completed[-10:]:  # Show last 10
        print(f"  - {instant.instant_time}")
    if len(completed) > 10:
        print(f"  ... ({len(completed) - 10} more)")

    print(f"\nDelta commits since last compaction: {delta_commits}")
    print()

    return 0


if __name__ == "__main__":
    sys.exit(main())
