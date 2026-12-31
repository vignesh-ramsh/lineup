"""Who a job runs as, in a real worker: whoever queued it, with their roles, and nobody at all when nobody did."""

import json
import os
from pathlib import Path

import arc
from arc.settings import set_process_actor
from arc.testing import lineup_worker, run_checks, until
from relay.ambient import _call_context
from relay.shapes import CallContext

JOB = '''
import json
import arc

async def tell(case):
    who = arc.relay.context()
    told = [case, who.user, who.username, who.fullname, list(who.roles), who.is_cli, arc.relay.request() is None]
    await arc.relay.save("trialnote", {"title": json.dumps(told)})
'''

SIGNED_IN = CallContext(request_id="r1", user="ada@x.io", username="ada", fullname="Ada L", roles=("HR",))


async def main(check):
    (Path(os.environ["ARC_PROJECT_ROOT"]) / "plugins" / "trial" / "trial" / "caller_job.py").write_text(JOB)
    from trial import caller_job

    async def told():
        rows = await arc.pgdb.fetch("SELECT title, created_by FROM trialnote WHERE title LIKE '[%'")
        found = {json.loads(row["title"])[0]: (json.loads(row["title"])[1:], row["created_by"]) for row in rows}
        return found

    with lineup_worker():
        token = _call_context.set(SIGNED_IN)
        await arc.relay.enqueue(caller_job.tell, "user")
        _call_context.reset(token)
        await arc.relay.enqueue(caller_job.tell, "nobody")
        set_process_actor("cli:me@here")
        await arc.relay.enqueue(caller_job.tell, "terminal")
        set_process_actor(None)
        got = await until(told, lambda found: len(found) == 3, 40)

    check("a user's job has the user", got.get("user") == (["ada@x.io", "ada", "Ada L", ["HR"], False, True], "ada"), got)
    check("a terminal's job has every role", got.get("terminal") == (["cli:me@here", None, None, ["*"], True, True], "cli:me@here"), got)
    who, recorded = got.get("nobody", (None, ""))
    check("a job nobody queued has no user and no roles", who == [None, None, None, [], False, True] and recorded.startswith("job:"), got)

    rows = await arc.pgdb.fetch("SELECT triggered_by, payload FROM _job_log WHERE task_name LIKE '%caller_job.tell' AND request_id = 'r1'")
    check("the job history names the user by username", [row["triggered_by"] for row in rows] == ["ada"], rows)


run_checks(main)
