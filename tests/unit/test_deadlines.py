from rundra.deadlines import command_deadline, command_timeout, deadline_after


def test_nested_probes_do_not_extend_wait_deadline() -> None:
    with command_deadline(deadline_after(1)):
        with command_deadline(deadline_after(30)):
            assert 0 < command_timeout(300) <= 1
        with command_deadline(None):
            assert 0 < command_timeout(300) <= 1
    assert command_timeout(300) == 300
