"""The checks in tests/live, in a throw-away project with a real database and Redis (see arc.testing; needs ARC_TEST_PG_DSN)."""

from pathlib import Path

import pytest
from arc.testing import live_project


@pytest.mark.parametrize("script", ["jobs.py", "restarts.py", "caller.py"])
def test_jobs(tmp_path, script):
    with live_project(tmp_path, Path(__file__).parents[2]) as project:
        project.run(Path(__file__).parent / "live" / script)
