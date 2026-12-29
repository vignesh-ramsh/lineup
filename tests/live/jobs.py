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

    async def run_scheduled():
        """What the scheduler sends when a job's time has come. Gives the id of the run."""
        kicker = arc.lineup.registered("trial.nightly").kicker().with_labels(schedule_id="trial")
        return (await kicker.kiq()).task_id

    async def run_row(task_id):
        """The one row of that run."""
        rows = await arc.pgdb.fetch("SELECT * FROM _job_log WHERE task_id = $1", task_id)
        return rows[0] if len(rows) == 1 else {"status": f"{len(rows)} rows"}

    async def notes():
        return await arc.pgdb.fetch_val("SELECT count(*) FROM trialnote WHERE title LIKE 'nightly %'")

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

        run = await run_scheduled()
        got = await until(lambda: run_row(run), lambda row: row["status"] == "Running")
        check("a scheduled job has a row while it runs", (got["status"], got["job_type"]) == ("Running", "Scheduler"), got)
        got = await until(lambda: run_row(run), lambda row: row["status"] in ENDED)
        check("the same row says how it ended", (got["status"], await notes()) == ("success", 1), got)

        killed = await run_scheduled()
        await until(lambda: run_row(killed), lambda row: row["status"] == "Running")
        await start_slow("Jkill")
        os.killpg(worker.pid, signal.SIGKILL)
        worker.wait()
        await asyncio.sleep(0.5)
        got = await orders("Jkill")
        check("worker killed in the middle of a job: nothing half saved", got == [], got)

    marked = await arc.lineup._fail_abandoned_runs()
    got = await run_row(killed)
    check("a run whose worker may still be alive is left alone", (marked, got["status"]) == (0, "Running"), (marked, got))
    # as if a minute had passed without a sign of the worker; of the queued job too, which has to run again
    await arc.pgdb.execute("UPDATE _job_log SET started_at = now() - interval '90 s', lease_expires_at = now() - interval '1 s' WHERE status = 'Running'")
    marked = await arc.lineup._fail_abandoned_runs()
    got = await run_row(killed)
    check("worker killed: the scheduled run is failed", (marked, got["status"], got["error"]) == (1, "failed", "The worker stopped before the job finished."), (marked, got))
    check("it ended at the last sign of life", 25 < (got["finished_at"] - got["started_at"]).total_seconds() < 35 and got["duration_ms"] is None, got)
    again = await arc.lineup._reap_and_run_stale()
    got = again, await job_statuses("Jkill"), await orders("Jkill")
    check("the killed worker may be back soon: the job waits for it in its queue", got == (1, {"slow": "Queued"}, []), got)
    with lineup_worker():
        await until(lambda: job_statuses("Jkill"), lambda found: found.get("slow") in ENDED)
    got = await orders("Jkill"), (await run_row(killed))["status"], await notes()
    check("only the queued job runs again, not the scheduled one", got == (["a", "b"], "failed", 1), got)

    # the database was away when the job started, so the row is only made at the end
    now = arc.tz.utcnow()
    await arc.lineup._log_job_finished(
        task_id="cut-off", task_name="trial.nightly", queue="default", job_type="Scheduler", queued_by="trial",
        status="cancelled", error="job was cancelled", started_at=now, finished_at=now,
    )  # fmt: skip
    got = await arc.pgdb.fetch("SELECT status, job_type FROM _job_log WHERE task_id = 'cut-off'")
    check("a scheduled job that is cancelled is recorded", got == [{"status": "cancelled", "job_type": "Scheduler"}], got)


run_checks(main)
