from __future__ import annotations

from ssync.space_sync.lab_cycle import CYCLE_PAYLOADS, LabCycle


def test_cycle_covers_all_sizes_and_nested_then_repeats() -> None:
    cycle = LabCycle()
    cycle.start(10)
    seen = []
    for step in range(len(CYCLE_PAYLOADS)):
        payload, info = cycle.upcoming()
        seen.append(payload)
        assert info == {"run": 1, "pass": 1, "step": step + 1, "steps": 7}
        cycle.started()
        cycle.finished(info, True, 11 + step)
    assert seen == ["1kib", "64kib", "1mib", "16mib", "64mib", "256mib", "nested"]
    assert cycle.upcoming()[0] == "1kib" and cycle.upcoming()[1]["pass"] == 2
    cycle.start(30)  # Duplicate starts do not reset a running cycle.
    assert cycle.completed == cycle.passed == 7 and cycle.failed == 0


def test_cycle_continues_failures_and_ignores_old_completion_after_restart() -> None:
    cycle = LabCycle()
    cycle.start(0)
    _, first = cycle.upcoming()
    cycle.started()
    cycle.finished(first, False, 2)
    assert cycle.enabled and cycle.failed == 1 and cycle.next_at == 0
    assert cycle.upcoming()[0] == "64kib"
    _, old = cycle.upcoming()
    cycle.started()
    cycle.stop()
    assert not cycle.enabled
    cycle.start(4)
    cycle.finished(old, True, 5)
    assert cycle.run == 2 and cycle.completed == 0
    assert cycle.upcoming()[0] == "1kib"


def test_preparation_error_stops_cycle_and_is_cleared_on_restart() -> None:
    cycle = LabCycle()
    cycle.start(0)
    cycle.stop("Could not prepare test file")
    assert not cycle.status(None)["enabled"]
    assert cycle.status(None)["error"] == "Could not prepare test file"
    cycle.start(1)
    assert cycle.error == "" and cycle.enabled


def test_cancelled_cycle_trials_are_separate_from_failures() -> None:
    cycle = LabCycle()
    cycle.start(0)
    _, info = cycle.upcoming()
    cycle.started()
    cycle.stop()
    cycle.finished(info, False, 1, cancelled=True)
    assert cycle.completed == cycle.cancelled == 1
    assert cycle.passed == cycle.failed == 0
    assert cycle.status(None)["cancelled"] == 1


def test_cycle_complete_marks_finished_and_resets_pass_failures() -> None:
    cycle = LabCycle()
    cycle.start(0)
    _, info = cycle.upcoming()
    cycle.started()
    cycle.finished(info, False, 1)
    assert cycle.pass_failed == 1
    cycle.complete()
    assert not cycle.enabled
    assert cycle.status(None)["finished"] is True
    cycle.start(2)
    assert cycle.enabled and cycle.pass_failed == 0
    assert cycle.status(None)["finished"] is False
