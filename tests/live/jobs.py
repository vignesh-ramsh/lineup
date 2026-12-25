"""Background jobs through a real worker: each one is saved whole or not at all, also when the worker is killed."""

import asyncio
import os
import signal

import arc
from arc.testing import job_statuses, lineup_worker, orders, run_checks, until
from trial import jobs

ENDED = {"success", "failed", "cancelled"}


async def main(check):
    names = [
        "two", "second_fails", "one_on_its_own", "queues_a_job", "queues_a_job_then_fails", "row_by_row", "idle_too_long",
    ]  # fmt: skip

    async def all_statuses():
        return [(await job_statuses(f"J{name}")).get(name) for name in names]

    async def result(name):
        return await orders(f"J{name}"), await job_statuses(f"J{name}")

    async def start_slow(n):
        await arc.relay.enqueue(jobs.slow, n)
        await until(lambda: job_statuses(n), lambda found: found.get("slow") == "Running")
        await asyncio.sleep(1)  # its first row is written, the second is not

    with lineup_worker() as worker:
        for name in names:
            await arc.relay.enqueue(getattr(jobs, name), f"J{name}")
        await until(all_statuses, lambda found: set(found) <= ENDED, 40)
        await until(lambda: job_statuses("Jqueues_a_job"), lambda found: found.get("child") in ENDED)

        got = await result("two")
        check("both saves kept", got == (["a", "b"], {"two": "success"}), got)
        got = await result("second_fails")
        check("second save fails: first undone, job failed", got == ([], {"second_fails": "failed"}), got)
        got = await result("one_on_its_own")
        check("a new_transaction save survives the failure", got == (["a"], {"one_on_its_own": "failed"}), got)
        got = await result("queues_a_job")
        check("a job queued by a job runs after the commit", got == (["a", "c"], {"queues_a_job": "success", "child": "success"}), got)
        got = await result("queues_a_job_then_fails")
        check("a job queued by a job that fails never exists", got == ([], {"queues_a_job_then_fails": "failed"}), got)
        got = await result("row_by_row")
        check("row by row: the rows before the failure are kept", got == (["0", "1", "2"], {"row_by_row": "failed"}), got)
        got = await result("idle_too_long")
        check("transaction ended by the idle limit: failed, nothing half saved", got == ([], {"idle_too_long": "failed"}), got)

        await start_slow("Jkill")
        os.killpg(worker.pid, signal.SIGKILL)
        worker.wait()
        await asyncio.sleep(0.5)
        got = await orders("Jkill")
        check("worker killed in the middle of a job: nothing half saved", got == [], got)

    # a scheduled job has no row until it ends, so its only record is this one
    now = arc.tz.utcnow()
    await arc.lineup._log_job_finished(
        task_id="cut-off", task_name="trial.nightly", queue="default", job_type="Scheduler", queued_by="trial",
        status="cancelled", error="job was cancelled", started_at=now, finished_at=now,
    )  # fmt: skip
    got = await arc.pgdb.fetch("SELECT status, job_type FROM _job_log WHERE task_id = 'cut-off'")
    check("a scheduled job that is cancelled is recorded", got == [{"status": "cancelled", "job_type": "Scheduler"}], got)


run_checks(main)
