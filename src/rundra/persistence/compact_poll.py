"""Private indexes for compact reconciliation. No I/O to the target inside a transaction."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable, Iterable, Mapping
from typing import BinaryIO, NamedTuple

from rundra.domain.states import ExecutionState, validate_execution_transition
from rundra.persistence.errors import RunStoreConflictError, RunStoreError

type Cursors = dict[str, tuple[int, str]]
type Resolve = Callable[
    [ExecutionState, str, bool, int | None], tuple[ExecutionState, str, int | None]
]


class Fact(NamedTuple):
    ordinal: int
    kind: str
    attempt: int
    code: int | None
    timestamp: int
    node: str


class Snapshot(NamedTuple):
    generation: int
    workers: tuple[str, ...]
    cursors: Cursors


class Sample(NamedTuple):
    completed: int
    first_start: int | None
    last_finish: int | None


def has_table(db: sqlite3.Connection, name: str) -> bool:
    return (
        db.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?", (name,)
        ).fetchone()
        is not None
    )


def require_complete(db: sqlite3.Connection, total: int) -> None:
    if db.execute(
        "SELECT COUNT(*), MIN(ordinal), MAX(ordinal), COUNT(scheduler_id) FROM task_state"
    ).fetchone() != (total, 0, total - 1, total):
        raise RunStoreError("Compact Task state is not fully initialized")


def _generation(db: sqlite3.Connection) -> tuple[int, int]:
    if not has_table(db, "poll_version"):
        return 0, 0
    generation, count = db.execute(
        "SELECT generation, finishes FROM poll_version"
    ).fetchone()
    return int(generation), int(count)


def _install(db: sqlite3.Connection) -> None:
    # Each DDL statement belongs to the caller's transaction. executescript
    # would implicitly commit, even if a later journal event were corrupt.
    db.execute("CREATE TABLE poll_version(generation INTEGER, finishes INTEGER)")
    db.execute("INSERT INTO poll_version VALUES(0,0)")
    db.execute("CREATE TABLE poll_worker(id TEXT PRIMARY KEY, state TEXT, native TEXT)")
    db.execute(
        "CREATE TABLE poll_head(name TEXT PRIMARY KEY, size INTEGER, digest TEXT)"
    )
    db.execute(
        "CREATE TABLE poll_piece(name TEXT, offset INTEGER, body BLOB, PRIMARY KEY(name,offset)) WITHOUT ROWID"
    )
    db.execute(
        "CREATE TABLE poll_fact(ordinal INTEGER, kind TEXT, attempt INTEGER, code INTEGER, stamp INTEGER, node TEXT, PRIMARY KEY(ordinal,kind)) WITHOUT ROWID"
    )
    db.execute("CREATE INDEX poll_time ON poll_fact(kind,stamp)")


def _install_totals(db: sqlite3.Connection) -> None:
    # Install after the initial bulk update. Triggers keep totals correct for
    # other writers (cancellation, retry recovery and result retrieval).
    db.execute(
        "CREATE TABLE poll_total(execution TEXT, retrieval TEXT, n INTEGER, PRIMARY KEY(execution,retrieval)) WITHOUT ROWID"
    )
    db.execute(
        "INSERT INTO poll_total SELECT execution_state,retrieval_state,count(*) FROM task_state GROUP BY execution_state,retrieval_state"
    )
    db.execute(
        "CREATE INDEX poll_failed ON task_state(ordinal) WHERE execution_state='FAILED'"
    )
    add = """
        INSERT INTO poll_total VALUES(NEW.execution_state,NEW.retrieval_state,1)
        ON CONFLICT(execution,retrieval) DO UPDATE SET n=n+1;
    """
    remove = """
        UPDATE poll_total SET n=n-1
        WHERE execution=OLD.execution_state AND retrieval=OLD.retrieval_state;
    """
    invalidate = (
        "DELETE FROM poll_worker; UPDATE poll_version SET generation=generation+1;"
    )
    db.execute(
        f"CREATE TRIGGER poll_insert AFTER INSERT ON task_state BEGIN {add} {invalidate} END"
    )
    db.execute(
        f"CREATE TRIGGER poll_delete AFTER DELETE ON task_state BEGIN {remove} {invalidate} END"
    )
    db.execute(f"""CREATE TRIGGER poll_assignment AFTER UPDATE OF scheduler_id ON task_state
        WHEN OLD.scheduler_id IS NOT NEW.scheduler_id BEGIN {invalidate} END""")
    db.execute(f"""CREATE TRIGGER poll_update AFTER UPDATE OF execution_state,retrieval_state ON task_state
        WHEN OLD.execution_state!=NEW.execution_state OR OLD.retrieval_state!=NEW.retrieval_state
        BEGIN {remove} {add} END""")


def _merge_fact(db: sqlite3.Connection, fact: Fact) -> int:
    legacy = fact.kind == "legacy"
    if legacy:
        fact = fact._replace(kind="FINISH")
    previous = db.execute(
        "SELECT attempt,code,stamp,node FROM poll_fact WHERE ordinal=? AND kind=?",
        (fact.ordinal, fact.kind),
    ).fetchone()
    if previous is not None:
        if legacy:
            if previous[1] != fact.code:
                raise ValueError("Compact legacy Task outcome conflicts")
            return 0
        if previous[0] == fact.attempt and previous != fact[2:]:
            raise ValueError(f"Compact Task {fact.kind} events conflict")
        if previous[0] >= fact.attempt:
            return 0
    db.execute("INSERT OR REPLACE INTO poll_fact VALUES(?,?,?,?,?,?)", fact)
    db.execute("INSERT OR IGNORE INTO touched VALUES(?)", (fact.ordinal,))
    return int(previous is None and fact.kind == "FINISH")


def _update_tasks(db: sqlite3.Connection, resolve: Resolve) -> None:
    last = -1
    while True:
        rows = db.execute(
            """SELECT t.ordinal, t.execution_state, t.scheduler_id, t.native_state,
                      t.exit_code, t.attempt, s.attempt, f.attempt, f.code
               FROM touched a CROSS JOIN task_state t ON t.ordinal=a.ordinal
               LEFT JOIN poll_fact s ON s.ordinal=t.ordinal AND s.kind='START'
               LEFT JOIN poll_fact f ON f.ordinal=t.ordinal AND f.kind='FINISH'
               WHERE a.ordinal>? AND t.execution_state NOT IN ('SUCCEEDED','FAILED','CANCELLED')
               ORDER BY a.ordinal LIMIT 512""",
            (last,),
        ).fetchall()
        if not rows:
            return
        writes = []
        for (
            ordinal,
            state,
            worker,
            native,
            old_code,
            old_attempt,
            start,
            finish,
            code,
        ) in rows:
            current = ExecutionState(state)
            execution, observed, exit_code = resolve(
                current, worker, start is not None, code
            )
            attempt = (
                finish
                if finish is not None
                else start
                if start is not None
                else old_attempt
            )
            if (execution.value, observed, exit_code, attempt) != (
                state,
                native,
                old_code,
                old_attempt,
            ):
                validate_execution_transition(current, execution)
                writes.append((execution.value, observed, exit_code, attempt, ordinal))
        db.executemany(
            "UPDATE task_state SET execution_state=?,native_state=?,exit_code=?,attempt=? WHERE ordinal=?",
            writes,
        )
        last = rows[-1][0]


def _save_cursors(
    db: sqlite3.Connection, cursors: Cursors, previous: Cursors, data: BinaryIO
) -> None:
    db.execute("DELETE FROM poll_head")
    db.executemany(
        "INSERT INTO poll_head VALUES(?,?,?)", ((k, *v) for k, v in cursors.items())
    )
    # Retain small raw snapshots for journal_cache() diagnostics, not polling.
    if not previous or sum(size for size, _ in cursors.values()) > 64 * 1024**2:
        db.execute("DELETE FROM poll_piece")
    if sum(size for size, _ in cursors.values()) > 64 * 1024**2:
        return
    data.seek(0)
    for name, (size, _) in cursors.items():
        offset = previous.get(name, (0, ""))[0]
        while offset < size:
            block = data.read(min(256 * 1024, size - offset))
            if not block:
                raise RunStoreError("Truncated local journal spool")
            db.execute("INSERT INTO poll_piece VALUES(?,?,?)", (name, offset, block))
            offset += len(block)


class CompactPollStore:
    """A poll reads a snapshot, performs remote I/O, then commits by generation."""

    def __init__(self, connect: Callable[[], sqlite3.Connection], total: int) -> None:
        self.connect = connect
        self.total = total

    def snapshot(self) -> Snapshot:
        try:
            with self.connect() as db:
                db.execute("BEGIN")
                generation, _ = _generation(db)
                workers: tuple[str, ...] = ()
                heads: Cursors = {}
                if generation:
                    workers = tuple(
                        row[0]
                        for row in db.execute(
                            "SELECT id FROM poll_worker ORDER BY rowid"
                        )
                    )
                    heads = {
                        name: (size, digest)
                        for name, size, digest in db.execute("SELECT * FROM poll_head")
                    }
                if not workers:
                    require_complete(db, self.total)
                    workers = tuple(
                        row[0]
                        for row in db.execute(
                            "SELECT scheduler_id FROM task_state GROUP BY scheduler_id ORDER BY MIN(ordinal)"
                        )
                    )
                return Snapshot(generation, workers, heads)
        except sqlite3.Error as error:
            raise RunStoreError("Could not read compact polling state") from error

    def apply(
        self,
        snapshot: Snapshot,
        observations: Mapping[str, tuple[str, str]],
        facts: Iterable[Fact],
        resolve: Resolve,
        cursors: Cursors,
        data: BinaryIO,
        *,
        reset: bool,
    ) -> Sample:
        try:
            with self.connect() as db:
                db.execute("BEGIN IMMEDIATE")
                generation, finished = _generation(db)
                if snapshot.generation != generation:
                    raise RunStoreConflictError(
                        "Another poll updated compact Task state"
                    )
                if not generation:
                    require_complete(db, self.total)
                    _install(db)
                old = {
                    worker: (state, native)
                    for worker, state, native in db.execute("SELECT * FROM poll_worker")
                }
                if (
                    reset
                    or old != observations
                    or cursors != snapshot.cursors
                    or not generation
                ):
                    db.execute("CREATE TEMP TABLE touched(ordinal INTEGER PRIMARY KEY)")
                    if reset:
                        db.execute("DELETE FROM poll_fact")
                        finished = 0
                    for fact in facts:
                        if not 0 <= fact.ordinal < self.total:
                            raise ValueError("Compact Task ordinal out of range")
                        finished += _merge_fact(db, fact)
                    if reset or old != observations:
                        db.execute("CREATE TEMP TABLE changed(worker TEXT PRIMARY KEY)")
                        db.executemany(
                            "INSERT INTO changed VALUES(?)",
                            (
                                (key,)
                                for key, value in observations.items()
                                if reset or old.get(key) != value
                            ),
                        )
                        db.execute("""INSERT OR IGNORE INTO touched
                            SELECT ordinal FROM task_state WHERE scheduler_id IN (SELECT worker FROM changed)
                            AND execution_state NOT IN ('SUCCEEDED','FAILED','CANCELLED')""")
                        db.execute("DELETE FROM poll_worker")
                        db.executemany(
                            "INSERT INTO poll_worker VALUES(?,?,?)",
                            (
                                (worker, *observations[worker])
                                for worker in snapshot.workers
                            ),
                        )
                    _update_tasks(db, resolve)
                    if not generation:
                        _install_totals(db)
                    if reset or cursors != snapshot.cursors:
                        _save_cursors(
                            db, cursors, {} if reset else snapshot.cursors, data
                        )
                    db.execute(
                        "UPDATE poll_version SET generation=generation+1,finishes=?",
                        (finished,),
                    )
                first = db.execute(
                    "SELECT MIN(stamp) FROM poll_fact WHERE kind='START'"
                ).fetchone()[0]
                last = db.execute(
                    "SELECT MAX(stamp) FROM poll_fact WHERE kind='FINISH'"
                ).fetchone()[0]
                return Sample(finished, first, last)
        except sqlite3.Error as error:
            raise RunStoreError(
                f"Could not reconcile compact journal: {error}"
            ) from error
