"""A job that never finishes must not keep its database connection for ever. The runner cancels it after
the time limit (per task, or `lineup_job_timeout_seconds`) and the cancellation releases the connection."""

import asyncio
import types

import pytest
from lineup import _DEFAULT_JOB_TIMEOUT_SECONDS, JOB_TIMEOUT_KEY, LineupProvider
from lineup.cli import job_concurrency_per_queue


def _provider(setting=None, per_task=None):
    p = LineupProvider.__new__(LineupProvider)
    values = {} if setting is None else {JOB_TIMEOUT_KEY: setting}

    def get(key):
        if key not in values:
            raise KeyError(key)
        return values[key]

    p._kernel = types.SimpleNamespace(settings=types.SimpleNamespace(get=get), has=lambda name: False)
    p._task_timeouts = per_task or {}
    return p


def test_the_default_limit_applies_when_nothing_is_set():
    assert _provider()._job_timeout_for("a.b") == _DEFAULT_JOB_TIMEOUT_SECONDS


def test_zero_in_settings_means_no_limit():
    assert _provider(setting=0)._job_timeout_for("a.b") is None


def test_a_task_limit_beats_the_setting_and_zero_there_means_unlimited():
    p = _provider(setting=30, per_task={"a.slow": 3600.0, "a.free": 0.0})
    assert p._job_timeout_for("a.slow") == 3600.0
    assert p._job_timeout_for("a.free") is None
    assert p._job_timeout_for("a.other") == 30


def test_an_unusable_setting_falls_back_to_the_default():
    assert _provider(setting="soon")._job_timeout_for("a.b") == _DEFAULT_JOB_TIMEOUT_SECONDS
    assert _provider(setting=-5)._job_timeout_for("a.b") == _DEFAULT_JOB_TIMEOUT_SECONDS


async def test_a_hung_job_is_cancelled_releases_what_it_holds_and_says_why():
    released = asyncio.Event()

    async def hangs():
        try:
            await asyncio.sleep(3600)  # stands in for `async with acquire(): await something_that_never_returns()`
        finally:
            released.set()

    with pytest.raises(TimeoutError, match="longer than 0.05s"):
        await _provider(setting=0, per_task={"a.hang": 0.05})._run_with_deadline("a.hang", hangs)
    assert released.is_set()


async def test_a_job_inside_its_limit_returns_its_result():
    async def quick():
        return 42

    assert await _provider(setting=5)._run_with_deadline("a.q", quick) == 42


async def test_a_timeout_raised_by_the_job_itself_is_not_relabelled():
    async def own():
        raise TimeoutError("the upstream api timed out")

    with pytest.raises(TimeoutError, match="upstream api"):
        await _provider(setting=5)._run_with_deadline("a.own", own)


async def test_with_no_limit_the_job_runs_to_completion():
    async def slowish():
        await asyncio.sleep(0.05)
        return "done"

    assert await _provider(setting=0)._run_with_deadline("a.s", slowish) == "done"


def test_a_worker_keeps_connections_free_for_job_bookkeeping():
    assert job_concurrency_per_queue(1, configured=None, pool_size=10) == 8
    assert job_concurrency_per_queue(2, configured=None, pool_size=10) == 4
    assert job_concurrency_per_queue(1, configured=None, pool_size=4) == 3
    assert job_concurrency_per_queue(1, configured=None, pool_size=2) == 2
    assert job_concurrency_per_queue(1, configured=None, pool_size=1) == 1


def test_an_explicit_concurrency_is_taken_as_given():
    assert job_concurrency_per_queue(1, configured=10, pool_size=10) == 10
    assert job_concurrency_per_queue(1, configured=None, pool_size=None) is None


def test_the_reaper_never_takes_a_batch_as_big_as_the_pool():
    from lineup import _reap_batch_size

    assert _reap_batch_size(10) == 2
    assert _reap_batch_size(40) == 10
    assert _reap_batch_size(2) == 1
    assert _reap_batch_size(None) == 10


async def test_a_job_runs_inside_relays_transaction_and_under_the_limit():
    seen = []

    async def run_in_transaction(call):
        seen.append("begin")
        try:
            return await call()
        except BaseException as exc:
            seen.append(type(exc).__name__)
            raise

    p = _provider(setting=0, per_task={"a.hang": 0.05})
    p._kernel.has = lambda name: name == "relay"
    p._kernel.get = lambda name: types.SimpleNamespace(run_in_transaction=run_in_transaction)

    async def ok():
        return 7

    assert await p._run_with_deadline("a.ok", ok) == 7
    with pytest.raises(TimeoutError, match="longer than"):
        await p._run_with_deadline("a.hang", lambda: asyncio.sleep(3600))
    assert seen == ["begin", "begin", "CancelledError"]  # so the transaction sees the cancellation and rolls back
