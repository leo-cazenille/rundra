"""Scratch index for one visibility attempt, independent from durable retrieval history."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterable, Iterator, Mapping
from contextlib import closing
from itertools import groupby

from rundra.domain.models import TaskId

type ShardRows = Iterable[tuple[str, Mapping[TaskId, int]]]


def collect_coverage(
    rows: ShardRows, *, total: int | None, selected: tuple[TaskId, ...] | None
) -> tuple[int, ShardRows]:
    """Spill validated outcomes to disk; never sum disjoint attempts as proof."""
    wanted = None if selected is None else frozenset(selected)
    covered = 0
    db = sqlite3.connect("")
    try:
        db.execute("PRAGMA temp_store=FILE")
        db.execute(
            "CREATE TABLE outcome(task TEXT PRIMARY KEY, part INTEGER, name TEXT, code INTEGER) WITHOUT ROWID"
        )
        for part, (name, items) in enumerate(rows):
            for task, code in items.items():
                ordinal = int(task.value.removeprefix("task_"))
                if total is not None and (
                    not 0 <= ordinal < total or TaskId.from_ordinal(ordinal) != task
                ):
                    raise ValueError(
                        f"Result shard Task {task} is outside the TaskSpace"
                    )
                if not db.execute(
                    "INSERT OR IGNORE INTO outcome VALUES(?,?,?,?)",
                    (task.value, part, name, code),
                ).rowcount:
                    raise ValueError(f"Result shards contain duplicate Task {task}")
                if wanted is None or task in wanted:
                    covered += 1
        db.commit()
        return covered, _replay(db)
    except BaseException:
        db.close()
        raise


def _replay(db: sqlite3.Connection) -> Iterator[tuple[str, Mapping[TaskId, int]]]:
    with closing(db):
        rows = db.execute("SELECT name,task,code FROM outcome ORDER BY part,task")
        for name, group in groupby(rows, lambda row: str(row[0])):
            yield name, {TaskId(task): code for _, task, code in group}
