"""What a reaped job row runs. The module attribute of a task is the queue wrapper, which needs a context
only a TaskIQ worker injects; the reaper must call the function the plugin wrote."""

import sys
import types

import pytest
from lineup import _ORIGINAL_FN_ATTR, LineupProvider


def _provider(tasks=None):
    p = LineupProvider.__new__(LineupProvider)  # no kernel/broker needed to resolve a target
    p._tasks = tasks or {}
    return p


def _decorated(original):
    def wrapped(*a, context=None, **k):  # stands in for the queue wrapper: unusable without a worker
        raise AttributeError("'Dependency' object has no attribute 'message'")

    setattr(wrapped, _ORIGINAL_FN_ATTR, original)
    return types.SimpleNamespace(original_func=wrapped)


async def _plain(n):
    return n


def test_the_registered_task_resolves_to_the_original_function_by_name():
    p = _provider({"demo.run": _decorated(_plain)})
    assert p._reapable_target("demo.run", "no.such.module", "run") is _plain


def test_registry_lookup_does_not_depend_on_the_module_being_importable():
    p = _provider({"demo.run": _decorated(_plain)})
    assert "_arc_relay_tasks_demo_x" not in sys.modules
    assert p._reapable_target("demo.run", "_arc_relay_tasks_demo_x", "run") is _plain


def test_an_unregistered_task_falls_back_to_the_module_path(monkeypatch):
    mod = types.ModuleType("fakeplugin_tasks")
    mod.run = _plain
    monkeypatch.setitem(sys.modules, "fakeplugin_tasks", mod)
    assert _provider()._reapable_target("demo.run", "fakeplugin_tasks", "run") is _plain


def test_the_module_fallback_unwraps_a_queue_wrapper(monkeypatch):
    mod = types.ModuleType("fakeplugin_tasks2")
    mod.run = _decorated(_plain)
    monkeypatch.setitem(sys.modules, "fakeplugin_tasks2", mod)
    assert _provider()._reapable_target("demo.run", "fakeplugin_tasks2", "run") is _plain


def test_a_task_nobody_loaded_and_no_module_fails_clearly():
    with pytest.raises(ModuleNotFoundError):
        _provider()._reapable_target("demo.run", "_arc_relay_tasks_nothing_here", "run")
