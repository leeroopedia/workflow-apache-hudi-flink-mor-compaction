"""
Hudi timeline inspection utilities.

Provides helpers for examining the Hudi table timeline to check compaction
status, count pending instants, and measure time since last compaction.
These are the Python-side equivalents of checks performed by:
  - CompactionUtil (util/CompactionUtil.java)
  - HoodieTimeline.filterCompletedInstants (common/table/timeline/HoodieTimeline.java)
"""

from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional

logger = logging.getLogger(__name__)

# Hudi timeline file patterns
COMPACTION_REQUESTED = re.compile(r"^(\d{14,17})\.compaction\.requested$")
COMPACTION_INFLIGHT = re.compile(r"^(\d{14,17})\.compaction\.inflight$")
COMPACTION_COMPLETED = re.compile(r"^(\d{14,17})\.compaction$")
DELTA_COMMIT = re.compile(r"^(\d{14,17})\.deltacommit$")


@dataclass
class TimelineInstant:
    """A single instant on the Hudi timeline.

    Attributes:
        instant_time: The timestamp of the instant (e.g., "20240101120000000").
        action: The action type (e.g., "compaction", "deltacommit").
        state: The state (requested, inflight, completed).
    """

    instant_time: str
    action: str
    state: str


class TimelineInspector:
    """Inspects a Hudi table timeline from the filesystem.

    The timeline is stored under ``<table_path>/.hoodie/`` as individual
    files. Each file represents an instant with its action type and state
    encoded in the filename.

    Args:
        table_path: Base path to the Hudi table.
    """

    def __init__(self, table_path: str) -> None:
        self._table_path = table_path
        self._timeline_path = os.path.join(table_path, ".hoodie")

    def _list_timeline_files(self) -> List[str]:
        """List all files in the timeline directory."""
        timeline_dir = Path(self._timeline_path)
        if not timeline_dir.is_dir():
            logger.warning("Timeline directory not found: %s", self._timeline_path)
            return []
        return [f.name for f in timeline_dir.iterdir() if f.is_file()]

    def get_pending_compaction_instants(self) -> List[TimelineInstant]:
        """Get all pending (requested) compaction instants.

        Returns:
            List of TimelineInstant objects for requested compactions,
            sorted by instant time.
        """
        instants = []
        for filename in self._list_timeline_files():
            match = COMPACTION_REQUESTED.match(filename)
            if match:
                instants.append(TimelineInstant(
                    instant_time=match.group(1),
                    action="compaction",
                    state="requested",
                ))
        return sorted(instants, key=lambda i: i.instant_time)

    def get_inflight_compaction_instants(self) -> List[TimelineInstant]:
        """Get all inflight compaction instants.

        Returns:
            List of TimelineInstant objects for inflight compactions.
        """
        instants = []
        for filename in self._list_timeline_files():
            match = COMPACTION_INFLIGHT.match(filename)
            if match:
                instants.append(TimelineInstant(
                    instant_time=match.group(1),
                    action="compaction",
                    state="inflight",
                ))
        return sorted(instants, key=lambda i: i.instant_time)

    def get_completed_compaction_instants(self) -> List[TimelineInstant]:
        """Get all completed compaction instants.

        Returns:
            List of TimelineInstant objects for completed compactions.
        """
        instants = []
        for filename in self._list_timeline_files():
            match = COMPACTION_COMPLETED.match(filename)
            if match:
                instants.append(TimelineInstant(
                    instant_time=match.group(1),
                    action="compaction",
                    state="completed",
                ))
        return sorted(instants, key=lambda i: i.instant_time)

    def count_delta_commits_since_last_compaction(self) -> int:
        """Count delta commits since the last completed compaction.

        Returns:
            Number of delta commits since the last compaction, or total
            delta commits if no compaction has been completed.
        """
        completed = self.get_completed_compaction_instants()
        last_compaction_time = completed[-1].instant_time if completed else ""

        count = 0
        for filename in self._list_timeline_files():
            match = DELTA_COMMIT.match(filename)
            if match and match.group(1) > last_compaction_time:
                count += 1

        return count
