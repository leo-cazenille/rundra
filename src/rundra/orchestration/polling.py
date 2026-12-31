"""Bounded observation of independent Runs; never submit work concurrently."""

from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from itertools import batched


def observe_many[T, R](
    items: Sequence[T], observe: Callable[[T], R], *, parallel: bool = True
) -> tuple[R, ...]:
    """Keep campaign order and inherit per-command deadlines in each thread."""
    if not parallel or len(items) < 2:
        return tuple(map(observe, items))
    ordered: list[R] = []
    with ThreadPoolExecutor(max_workers=4, thread_name_prefix="rundra-poll") as pool:
        for batch in batched(items, 4):
            pending = [pool.submit(copy_context().run, observe, item) for item in batch]
            ordered.extend(future.result() for future in pending)
    return tuple(ordered)


class PollCadence:
    """Explicit intervals are fixed. Back off idle and transient polls separately."""

    def __init__(self, base: float, adaptive: bool) -> None:
        self.base = base
        self.adaptive = adaptive
        self.previous: object = object()
        self.idle = 0

    def next_delay(self, progress: object) -> float:
        if not self.adaptive:
            return self.base
        self.idle = min(self.idle + 1, 8) if self.previous == progress else 0
        self.previous = progress
        return min(max(30.0, self.base), self.base * (1 << (self.idle // 2)))

    def retry_delay(self, failures: int) -> float:
        self.idle = 0
        if not self.adaptive:
            return self.base
        return min(
            max(60.0, self.base), self.base * (1 << min(6, max(0, failures - 1)))
        )
