"""Propagate a caller's remaining wall-clock budget to nested transport calls."""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from time import monotonic

_deadline: ContextVar[float | None] = ContextVar("command_deadline", default=None)


def deadline_after(timeout: float | None) -> float | None:
    return None if timeout is None else monotonic() + timeout


@contextmanager
def command_deadline(deadline: float | None) -> Iterator[None]:
    outer = _deadline.get()
    if outer is not None:
        deadline = outer if deadline is None else min(outer, deadline)
    token = _deadline.set(deadline)
    try:
        yield
    finally:
        _deadline.reset(token)


def command_timeout(default: float) -> float:
    deadline = _deadline.get()
    if deadline is None:
        return default
    return min(default, max(0.001, deadline - monotonic()))
