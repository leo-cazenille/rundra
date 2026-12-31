from contextvars import ContextVar
from threading import Barrier, get_ident

from rundra.orchestration.polling import PollCadence, observe_many


def test_explicit_interval_and_adaptive_reset() -> None:
    fixed = PollCadence(2, False)
    idle = PollCadence(2, True)
    for n in range(20):
        assert fixed.next_delay("queued") == fixed.retry_delay(n + 1) == 2
    assert [idle.next_delay("queued") for _ in range(10)] == [
        2,
        2,
        4,
        4,
        8,
        8,
        16,
        16,
        30,
        30,
    ]
    assert idle.next_delay("running") == 2
    assert [idle.retry_delay(n) for n in [1, 2, 3, 8]] == [2, 4, 8, 60]
    assert idle.next_delay("running") == 2


def test_observers_inherit_deadline_and_return_in_input_order() -> None:
    token = ContextVar("deadline")
    token.set(42)
    barrier = Barrier(4)

    def observe(number: int) -> tuple[int, int, int]:
        barrier.wait(timeout=5)
        return number, token.get(), get_ident()

    rows = observe_many(tuple(range(8)), observe)
    assert len({row[2] for row in rows}) == 4
    assert [(row[0], row[1]) for row in rows] == [(n, 42) for n in range(8)]
