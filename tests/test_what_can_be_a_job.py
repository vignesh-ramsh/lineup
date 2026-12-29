"""What is refused when a job is declared or queued, instead of never running or failing after its work is done."""

import functools

import pytest
from lineup import LineupProvider, _check_cron, _refuse_sync


@pytest.mark.parametrize("cron", [
    "* * * * *", "*/5 * * * *", "0 23 * * *", "15,45 8-18 * * mon-fri", "0 0 1,15 1-12 *", "0 0 31 12 0", "10-50/10 */2 * * 1-5",
    "0 0 * * Sunday", "0 0 * * fri-mon", "0 0 * * 6", "59 23 * * *",
])  # fmt: skip
def test_a_cron_that_can_run(cron):
    _check_cron(cron)


@pytest.mark.parametrize(("cron", "why"), [
    ("60 * * * *", "minute: use 0 to 59"), ("0 24 * * *", "hour: use 0 to 23"), ("0 0 0 * *", "day of the month: use 1 to 31"),
    ("0 0 32 * *", "day of the month"), ("0 0 * 13 *", "month: use 1 to 12"), ("0 0 * 0 *", "month"), ("0 0 * jan *", "month"),
    ("0 0 * * 7", "0 is Sunday"), ("0 0 * * 1-7", "0 is Sunday"), ("0 22-26 * * *", "hour"), ("0 22-2 * * *", "after the one it ends"),
    ("*/0 * * * *", "step"), ("*/x * * * *", "step"), ("5/10 * * * *", "write a range"), ("0 0 * *", "five parts"),
    ("0  0 * * *", "five parts"), ("soon * * * *", "minute"), ("-1 * * * *", "minute"), ("1,,2 * * * *", "minute"),
])  # fmt: skip
def test_a_cron_that_would_never_run(cron, why):
    with pytest.raises(ValueError, match=why):
        _check_cron(cron)


async def good():
    pass


def bad():
    pass


@functools.wraps(good)
def wrapped(*args):
    return good(*args)


def test_a_job_is_an_async_function():
    provider = LineupProvider.__new__(LineupProvider)
    for fn in (good, wrapped):
        _refuse_sync(fn)
    assert provider.check_resolvable(good) == (__name__, "good")
    with pytest.raises(TypeError, match="write it as `async def`"):
        provider.check_resolvable(bad)


def test_a_task_that_is_not_async_is_refused_when_it_is_declared():
    provider = LineupProvider.__new__(LineupProvider)
    provider._loading_plugin, provider._tasks = "shop", {}
    with pytest.raises(TypeError, match="write it as `async def`"):
        provider.task()(bad)


def test_sharing_is_switched_without_a_restart():
    from types import SimpleNamespace

    from lineup import sharing

    said = {}
    kernel = SimpleNamespace(settings=SimpleNamespace(declare=lambda key, **options: said.update({key: options["applies"]})))
    sharing.declare_settings(kernel)
    assert said == {"lineup_share_idle_workers": "live", "lineup_strict_queues": "live"}
