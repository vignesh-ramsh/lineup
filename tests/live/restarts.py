"""What becomes of jobs when workers stop, die or are busy, and when no worker is there."""

import asyncio
import os
import signal
import subprocess
import sys
from contextlib import contextmanager

import arc
import lineup
from arc.testing import job_statuses, orders, run_checks, until
from redis.asyncio import Redis
from trial import jobs

ENDED = {"success", "failed", "cancelled"}
# A worker as `arc lineup worker` is one, but quicker to give up on a job when it has to stop and to look for lost ones.
WORKER = """
import sys
import lineup, lineup.cli
lineup._REAP_INTERVAL_SECONDS = 0.5
lineup.cli.STOP_GRACE_SECONDS = float(sys.argv.pop())
from arc.cli import app
sys.argv = ["arc", "lineup", "worker"]
app()
"""


@contextmanager
def worker(grace=0.5):
    with open("worker.log", "a") as log:
        process = subprocess.Popen([sys.executable, "-c", WORKER, str(grace)], stdout=log, stderr=log, start_new_session=True)
    try:
        yield process
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
        process.wait()


async def row(n):
    return (await arc.pgdb.fetch("SELECT * FROM _job_log WHERE payload::text LIKE $1", f'%"{n}"%'))[0]


async def ended(n):
    return await until(lambda: row(n), lambda found: found["status"] in ENDED)


async def start(n, fn=jobs.slow, *args):
    await arc.relay.enqueue(fn, n, *args)
    await until(lambda: row(n), lambda found: found["status"] == "Running")
    await asyncio.sleep(0.5)


async def stop(process):
    process.send_signal(signal.SIGTERM)
    return await asyncio.to_thread(process.wait, 30)


@contextmanager
def redis():
    yield Redis(connection_pool=arc.lineup._broker_for("default").connection_pool)


async def forget_the_workers():
    with redis() as client:
        await client.delete(arc.lineup._announced_key("default"))


async def stopped(check):
    with worker(grace=10) as process:
        await start("S1")
        code = await stop(process)
    got = code, await job_statuses("S1"), await orders("S1")
    check("a worker that has to stop lets a job finish", got == (0, {"slow": "success"}, ["a", "b"]), got)

    with worker() as process:
        await start("S2")
        code = await stop(process)
    found = await row("S2")
    got = code, found["status"], found["error"], found["claim_token"], await orders("S2")
    check("one that takes too long goes back into the queue, with nothing saved", got == (0, "Queued", None, None, []), got)
    with worker():
        got = (await ended("S2"))["status"], await orders("S2"), (await row("S2"))["payload"].get("cut_off")
    check("the next worker runs it, and the stop is not held against it", got == ("success", ["a", "b"], None), got)


async def died(check):
    async def lease_ends():
        await arc.pgdb.execute("UPDATE _job_log SET lease_expires_at = now() - interval '1 s' WHERE status = 'Running'")

    counts = []
    for i in range(3):
        with worker() as process:
            if i == 0:
                await arc.relay.enqueue(jobs.kills_its_process, "D1")
            await asyncio.to_thread(process.wait, 20)
        await lease_ends()
        await arc.lineup._reap_and_run_stale()
        counts.append((await row("D1"))["status"])
    found = await row("D1")
    got = counts, found["error"], await orders("D1")
    check("a job that kills its worker is given up after three", got == (["Queued", "Queued", "failed"], lineup.GIVEN_UP, ["try0", "try1", "try2"]), got)
    check("and says when", found["finished_at"] is not None, found)


async def waiting(check):
    """The jobs of a queue are left to its workers, however long they wait there."""
    await arc.lineup.announce(["default"])
    for n in ("W1", "W2", "W3"):
        await arc.relay.enqueue(jobs.two, n)
        await arc.relay.wait_for_enqueued()
    await arc.pgdb.execute("UPDATE _job_log SET queued_at = queued_at - interval '10 min' WHERE payload::text LIKE '%\"W_\"%'")
    got = await arc.lineup._reap_and_run_stale(), [(await row(n))["status"] for n in ("W1", "W2", "W3")]
    check("every worker busy: waiting jobs are left alone", got == (0, ["Queued"] * 3), got)

    with redis() as client:
        name = arc.lineup._broker_for("default").queue_name
        await client.rpop(name)  # W1, the next one
        got = await arc.lineup._reap_and_run_stale(), await client.llen(name), [(await row(n))["status"] for n in ("W1", "W2", "W3")]
        check("a job Redis lost is sent again, and only that one", got == (1, 3, ["Queued"] * 3), got)
        got = await arc.lineup._reap_and_run_stale(), await client.llen(name)
        check("once", got == (0, 3), got)
        await client.delete(name)
        await arc.pgdb.execute("UPDATE _job_log SET queued_at = now() - interval '10 min' WHERE payload::text LIKE '%\"W_\"%'")
        got = await arc.lineup._reap_and_run_stale(), await client.llen(name)
        check("Redis lost everything: all are sent again", got == (3, 3), got)

        await forget_the_workers()
        await arc.pgdb.execute("UPDATE _job_log SET queued_at = now() - interval '10 min' WHERE payload::text LIKE '%\"W_\"%'")
        ran = 0
        while taken := await arc.lineup._reap_and_run_stale():  # a few at a time, to leave the others a connection
            ran += taken
        got = ran, [((await row(n))["status"], await orders(n)) for n in ("W1", "W2", "W3")]
        check("no worker anywhere: this process runs them", got == (3, [("success", ["a", "b"])] * 3), got)
        with worker():
            left = await until(lambda: client.llen(name), lambda length: length == 0)
            await asyncio.sleep(0.5)
        got = left, [await orders(n) for n in ("W1", "W2", "W3")], [(await row(n))["status"] for n in ("W1", "W2", "W3")]
        check("a worker that gets their messages later does not run them again", got == (0, [["a", "b"]] * 3, ["success"] * 3), got)


async def later(check):
    with worker():
        await arc.relay.enqueue(jobs.works_the_third_time, "L1", [0.2, 0.2])
        found = await ended("L1")
        got = found["status"], found["error"], await orders("L1")
        check("a job may ask to run again later", got == ("success", None, ["a", "try0", "try1", "try2"]), got)
        await arc.relay.enqueue(jobs.works_the_third_time, "L2", [0.2])
        found = await ended("L2")
        got = found["status"], found["error"], await orders("L2")
        check("no pause left: failed, with its own message", got == ("failed", "RetryLater: not yet", ["try0", "try1"]), got)
        await arc.relay.enqueue(jobs.works_the_third_time, "L3", [600])
        found = await until(lambda: row("L3"), lambda found: found["error"])
        await asyncio.sleep(2)
        again = await row("L3")
        pause = (found["lease_expires_at"] - arc.tz.utcnow()).total_seconds()
        got = again["status"], again["error"], await orders("L3"), 590 < pause < 600
        check("until then it waits, and says why", got == ("Queued", "not yet", ["try0"], True), (got, pause))


async def imported_again(check):
    """A task whose file was imported by hand is registered a second time, under a name no worker knows."""
    from trial.tasks.nightly import nightly

    before = await arc.pgdb.fetch_val("SELECT count(*) FROM trialnote")
    await arc.relay.enqueue(nightly)
    await arc.relay.wait_for_enqueued()
    name = "<direct>.nightly"
    with worker():
        await asyncio.sleep(2)
        await arc.pgdb.execute("UPDATE _job_log SET queued_at = queued_at - interval '10 min' WHERE task_name = $1", name)
        find = lambda: arc.pgdb.fetch("SELECT status, error FROM _job_log WHERE task_name = $1", name)  # noqa: E731
        found = await until(find, lambda rows: rows[0]["status"] in ENDED)
    got = [(one["status"], one["error"]) for one in found], await arc.pgdb.fetch_val("SELECT count(*) FROM trialnote") - before
    check("a task imported by hand runs when it is sent again", got == ([("success", None)], 1), got)


async def main(check):
    await stopped(check)
    await died(check)
    await waiting(check)
    await later(check)
    await imported_again(check)


run_checks(main)
