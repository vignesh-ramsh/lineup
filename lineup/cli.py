"""
lineup.cli — `arc lineup ...` commands.

Mounted via the `arc.plugins.cli` entry point, same mechanism as
pgdb.cli/redix.cli/authn.cli. `worker` and `scheduler` do a real
`arc.boot()` (task/schedule registration only happens inside every
plugin's own register(), same reason authn's admin CLI needs a real boot
— there's no other way to discover what's actually registered). `status`
stays a lightweight, no-boot connectivity probe, same shape as redix's own
status/connect (reads the URL straight off disk).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
import threading
import time
import warnings
from collections.abc import Awaitable, Callable
from typing import Any
from urllib.parse import urlparse

import redis as redis_sync
import typer
from rich.console import Console
from taskiq.cli.scheduler.run import SchedulerLoop
from taskiq.receiver import Receiver
from taskiq.scheduler.scheduler import TaskiqScheduler
from taskiq.schedule_sources import LabelScheduleSource

import arc
from arc.runtime import find_project_root
from arc.settings import SettingsManager

# A narrow, precedented exception, same shape as authn.cli importing
# pgdb.validation.ValidationError directly (docs/arc.MD §3.11) — lineup
# hard-requires redix and deliberately never declares its own duplicate
# settings key (lineup/__init__.py's module docstring), so this constant
# IS the single source of truth for "which settings key holds the URL".
# Hardcoding the string "redix_url" here instead would silently go stale
# if redix ever renamed it; importing the constant can't.
from redix import URL_KEY, LockLostError

from . import ANNOUNCE_SECONDS, STOP_GRACE_SECONDS
from .sharing import HomeSlots, IdleBorrower, guest_queue_names, sharing_enabled, strict_queues

app = typer.Typer(help="Commands for the lineup provider (durable jobs + scheduling).")
console = Console()
err_console = Console(stderr=True, style="bold red")
logger = logging.getLogger("lineup.cli")


def _url_from_disk() -> str:
    """Same lightweight, no-boot lookup redix.cli._url() uses — reused here
    only for `status`, which deliberately doesn't need a full arc.boot()."""
    root = find_project_root()
    if root is None:
        err_console.print(
            "Not inside an ARC project (no .arc/arc.toml found here or in any parent)."
        )
        raise typer.Exit(code=1)
    mgr = SettingsManager(root / ".arc")
    mgr.declare(URL_KEY, secret=True, type=str)  # a project that takes its secrets from the environment has no row for it
    url = mgr.get(URL_KEY, reveal=True)
    if url is None:
        err_console.print(
            f"'{URL_KEY}' is not set. Run: arc settings set {URL_KEY} redis://host:6379/0 --secret"
        )
        raise typer.Exit(code=1)
    return url


def _live_kernel():
    """The real Kernel instance arc.boot() just built. arc's own __getattr__/
    __dir__ (arc/arc/__init__.py) read this exact same module-private state
    to resolve arc.<capability> — there's no public `arc.kernel` capability
    (the Kernel is the container, not something a plugin exports, docs/
    arc.MD §3.1), so this is the sanctioned way to reach it directly."""
    from arc import _state

    return _state.get_kernel()


async def _open_all_capabilities(*, exclude: frozenset[str] = frozenset()) -> None:
    """Same duck-typed open() sweep gateway.__init__._open_all_capabilities
    does for every ASGI-served request — a worker/scheduler process isn't
    behind Gateway's lifespan at all, so it has to do this itself. Needed
    because a task function is ordinary plugin code and may call
    arc.relay.*/arc.pgdb.*/arc.redix.* same as any request handler would.

    `exclude` lets worker/scheduler skip lineup's own brokers here — they
    set is_worker_process/is_scheduler_process on each broker themselves
    before calling broker.startup() directly, which this generic sweep
    can't know to do (TaskIQ's startup() fires a different event,
    WORKER_STARTUP vs CLIENT_STARTUP, depending on that flag — calling
    lineup.open() first would start every broker under the wrong one)."""
    for name, cap in _live_kernel().capabilities().items():
        if name in exclude:
            continue
        open_fn = getattr(cap.instance, "open", None)
        if callable(open_fn):
            await open_fn()


async def _close_all_capabilities(*, exclude: frozenset[str] = frozenset()) -> None:
    # The last one opened first: the others need the database until they are closed (jobs that are cut off are recorded).
    for name, cap in reversed(_live_kernel().capabilities().items()):
        if name in exclude:
            continue
        close_fn = getattr(cap.instance, "close", None)
        if callable(close_fn):
            await close_fn()


def _boot() -> None:
    # worker/scheduler are long-running background processes — task code
    # (e.g. example_hr/tasks/onboarding.py's logger.info calls) needs a
    # configured root logger to actually be visible on the console, unlike
    # a short-lived request handler where nobody's watching stdout live.
    # arc.boot() (below) now owns this via arc.log (§3.10) — a bare
    # logging.basicConfig() call here used to do it directly, but would
    # now be a silent no-op every second time regardless (stdlib's
    # basicConfig only ever attaches handlers once per process) and,
    # worse, would race arc.log's own root-handler setup if it ran first.
    # taskiq.receiver.receiver logs its own startup banners ("Setting
    # unlimited number of async tasks...", "Listening started.", "Stopping
    # prefetching messages...", "The runner is stopped.") every time a
    # Receiver is constructed — including every retry _resilient_listen
    # does on the known, already-handled 5-second idle BRPOP timeout
    # (redis-py's default socket_timeout is shorter than BRPOP's own
    # block-forever semantics). That retry is harmless — the worker keeps
    # running — but on an idle queue it repeats every ~6 seconds, and each
    # retry constructs a FRESH Receiver that re-logs all four lines,
    # flooding the console. Raised to ERROR (WARNING isn't enough — the
    # "unlimited async tasks" line is itself a WARNING) specifically on
    # this one logger, not the whole "taskiq" namespace: taskiq.redis_broker
    # logs genuinely useful "Redis connection error" warnings on a REAL
    # connectivity problem, and those must stay visible.
    logging.getLogger("taskiq.receiver.receiver").setLevel(logging.ERROR)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", arc.ArcAdvisory)
        arc.boot()
    # Both commands are started through `arc`, but the work they run is other people's: without this, work with
    # nobody named behind it would count as a command typed at a terminal, which has every role.
    kernel = _live_kernel()
    run_as_service = getattr(kernel.get("relay"), "run_as_service", None) if kernel.has("relay") else None
    if callable(run_as_service):
        run_as_service()


#: Set by the SIGINT/SIGTERM handlers below. Whatever surfaces after it is set is the process
#: unwinding from a graceful stop; whatever surfaces without it is a failure.
_stop_requested = threading.Event()


def _request_stop(stop: Callable[[], object]) -> Callable[[], None]:
    """A signal handler that records that the stop was asked for, then does `stop`."""

    def handler() -> None:
        _stop_requested.set()
        stop()

    return handler


def _run_swallowing_shutdown_noise(coro: "asyncio.coroutines.Coroutine") -> None:
    """`asyncio.run(coro)`, but treats whatever surfaces AFTER a graceful
    stop was requested (Ctrl-C/SIGTERM) as expected noise rather than a
    crash. A BRPOP or the scheduler's poll loop cancelled mid-flight
    doesn't always unwind as a clean asyncio.CancelledError through
    taskiq_redis/redis-py/anyio (verified directly: a worker that
    successfully durably dispatched and ran a real job still printed a raw
    TimeoutError traceback from an in-flight BRPOP on shutdown).

    An error with NO stop requested is a failure and is reported as one: printed, logged, exit
    code 1. This used to swallow everything, so a scheduler that lost Redis printed
    "shutting down" and exited 0 — to systemd, to `arc run` and to `arc status` a clean stop,
    with the reason only at debug level."""
    try:
        asyncio.run(coro)
    except typer.Exit:
        raise
    except (KeyboardInterrupt, SystemExit):
        pass
    except BaseException as exc:
        if _stop_requested.is_set():
            logger.debug(f"shutdown-time noise (harmless): {exc!r}")
            return
        logger.error("lineup process stopped by an error: %r", exc, exc_info=exc)
        if isinstance(exc, Exception):
            arc.errors.capture(exc, source="lineup", stage="process")
            arc.errors.flush()  # this process is about to exit: let the report leave first
        err_console.print(f"lineup stopped because of an error: {type(exc).__name__}: {exc}")
        raise typer.Exit(code=1) from exc


def job_concurrency_per_queue(n_queues: int, *, configured: int | None, pool_size: int | None) -> int | None:
    """How many jobs one queue's listener may run at once, so that a worker process as a whole
    runs no more jobs than `lineup_concurrency` (or, by default, than its database pool has
    connections, less the two kept free for job bookkeeping). None = leave taskiq's own default, which is NO limit at all: every job a queue
    delivers starts immediately, each one wanting a connection, until the pool is empty and the
    rest time out waiting. Measured: 600 queued jobs against 8 workers pushed PostgreSQL to 97 of
    100 connections and failed 1,438 web requests. Never less than 1 per queue."""
    total = configured
    if not total:
        if not pool_size:
            return None
        # Keep a few connections free for the jobs' own bookkeeping: claiming a job, renewing its lease
        # every 20 s, writing its result, and the reaper. With every connection held by a running job, a
        # stuck job means the leases cannot be renewed, and every other process then re-runs those jobs.
        total = pool_size - (2 if pool_size >= 6 else 1 if pool_size >= 3 else 0)
    return max(1, total // max(1, n_queues))


async def _resilient_listen(
    broker,
    queue_name: str,
    shutdown_event: asyncio.Event,
    max_async_tasks: int | None = None,
    slots: HomeSlots | None = None,
) -> None:
    """Keeps a queue's Receiver listening indefinitely, surviving a
    transient failure instead of exiting — a worker sitting idle with
    nothing queued is the NORMAL case, not an error condition.

    The concrete failure this exists for: redis-py defaults every
    connection's `socket_timeout` to 5 SECONDS — a client-side read
    timeout, independent of BRPOP's own protocol-level "block forever"
    semantics. With nothing pushed to the queue for 5 idle seconds, the
    underlying socket read times out and raises a real
    `redis.exceptions.TimeoutError`, which `taskiq_redis.ListQueueBroker.
    listen()`'s own `except ConnectionError: continue` does NOT catch
    (`TimeoutError` doesn't subclass `ConnectionError`) — it propagates
    straight out of `Receiver.listen()`. Verified directly: a worker on
    an empty queue raised exactly this, exactly 5 seconds after starting,
    with no Ctrl-C involved at all.

    A fresh `Receiver` is constructed on every retry rather than reusing
    one across failures — cheap, and avoids any doubt about whether the
    previous attempt left `Receiver`'s own internal state (its prefetch
    semaphore, in-flight message queue) in a consistent place to resume
    from after being torn down mid-flight."""
    while not shutdown_event.is_set():
        receiver = Receiver(broker=broker, max_async_tasks=max_async_tasks)
        # `slots` (only when idle workers may help other queues, see lineup.sharing) is told about this
        # listener's job slots for as long as it listens, so an idle worker can lend them out. Each new
        # Receiver has a new semaphore, so it is registered again on every restart.
        sem = getattr(receiver, "sem", None)
        lend = slots is not None and sem is not None and bool(max_async_tasks)
        if lend:
            slots.attach(queue_name, sem, max_async_tasks)
        try:
            await receiver.listen(shutdown_event)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            if shutdown_event.is_set():
                return
            logger.debug(
                f"lineup worker: '{queue_name}' listener hiccup ({exc!r}), reconnecting..."
            )
            await asyncio.sleep(1)
        finally:
            if lend:
                slots.detach(queue_name, sem)


async def _consume(
    target: list[str],
    brokers: dict[str, Any],
    per_queue: int | None,
    shutdown_event: asyncio.Event,
) -> None:
    """What a worker does until it is told to stop: one listener per home queue, and the borrower
    that lets an idle worker run jobs of other queues when `lineup_share_idle_workers` is on
    (lineup.sharing). With that setting off the borrower only checks it once a second."""
    slots = HomeSlots()
    borrower = IdleBorrower(home_queues=target, slots=slots, shutdown_event=shutdown_event)

    async def announce() -> None:
        while not shutdown_event.is_set():
            helped = guest_queue_names(home=target, known=brokers, strict=strict_queues()) if sharing_enabled() else []
            try:
                await arc.lineup.announce([*target, *helped])
            except Exception as exc:  # noqa: BLE001 - Redis is away; the next round says it
                logger.warning(f"lineup worker: could not announce its queues: {exc}")
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(shutdown_event.wait(), ANNOUNCE_SECONDS)

    async def stop() -> None:
        """The listeners and the borrower wait for their running jobs; this makes sure that it does not take for ever."""
        await shutdown_event.wait()
        await arc.lineup.stop_jobs(STOP_GRACE_SECONDS)

    await asyncio.gather(
        *(_resilient_listen(brokers[name], name, shutdown_event, per_queue, slots) for name in target),
        borrower.run(),
        announce(),
        stop(),
    )


def _resolve_queues(requested: str | None) -> list[str]:
    """No `--queues`: every queue something has already declared (a
    `@arc.relay.task(queue=...)` somewhere). An explicit `--queues=...`
    isn't validated against that list — it can name a queue nothing has
    pre-declared at all (a purely ad hoc one, only ever used via
    `arc.relay.enqueue(fn, queue="...")` calls), so each requested name is
    passed through `ensure_queue()`, which creates that queue's broker (+
    its dispatch task) right here if this process hasn't touched it yet.
    Without this, a worker told to listen on a brand-new ad hoc queue name
    would have nothing registered for it at all, since boot only ever
    registers PRE-declared tasks — found exactly this way, verifying an ad
    hoc job against a real worker process."""
    if not requested:
        return arc.lineup.queues()
    wanted = [q.strip() for q in requested.split(",") if q.strip()]
    for q in wanted:
        arc.lineup.ensure_queue(q)
    return wanted


@app.command()
def status() -> None:
    """Check connectivity to the Redis/Valkey instance lineup would use (the same
    one redix is configured with — lineup has no separate URL of its own)."""
    url = _url_from_disk()
    parsed = urlparse(url)
    client = redis_sync.from_url(url, socket_connect_timeout=5, socket_timeout=5)
    try:
        start = time.monotonic()
        client.ping()
        elapsed = time.monotonic() - start
    except Exception as exc:
        err_console.print(
            f"lineup: FAILED to connect to {parsed.hostname}:{parsed.port or 6379} — {exc}"
        )
        raise typer.Exit(code=1)
    finally:
        client.close()
    console.print(
        f"[bold green]lineup: OK[/bold green] ({elapsed * 1000:.0f}ms) via redix's redix_url"
    )
    console.print("  run `arc lineup worker` / `arc lineup scheduler` to see registered queues.")


@app.command()
def worker(
    queues: str | None = typer.Option(
        None,
        "--queues",
        help="Comma-separated queue names to consume. Default: every registered queue.",
    ),
) -> None:
    """Consume durable jobs from one or more named queues in this one
    process (a queue is a Redis/Valkey LIST — one Receiver per queue, run
    concurrently via asyncio.gather, not one process per queue).

    With the setting `lineup_share_idle_workers` on, a worker that has nothing
    to do in its own queue also runs jobs of other queues (see lineup/sharing.py)."""
    _boot()

    async def _main() -> None:
        target = _resolve_queues(queues)
        if not target:
            err_console.print("no lineup queues are registered — nothing to consume.")
            raise typer.Exit(code=1)
        console.print(f"[bold]lineup worker[/bold] listening on: {', '.join(target)}")

        brokers = arc.lineup.broker_map()
        for name in target:
            brokers[name].is_worker_process = True
            await brokers[name].startup()
        # Bypasses arc.lineup.open() (which would restart brokers without
        # is_worker_process set above) but still needs its durable-queue
        # reaper running — a worker process is exactly where an abandoned
        # 'Running' row (this same process, an earlier crash) most needs
        # to be picked back up. See LineupProvider.start_reaper's docstring.
        arc.lineup.start_reaper()
        await _open_all_capabilities(exclude=frozenset({"lineup"}))
        # Long-running ARC process: join the process registry + reload
        # bridge (SIGUSR1 / reload-stamp poll -> local system.reload), same
        # as every gateway worker does in its own lifespan startup.
        arc.events.install_process_bridge(role="lineup-worker")
        arc.metrics.start_exporter(role="lineup-worker")
        arc.tracing.start_exporter(role="lineup-worker")
        arc.log.set_role("lineup-worker")

        shutdown_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, shutdown_event.set)

        pgdb = getattr(arc, "pgdb", None)  # opened above, so max_size is the size it really got
        per_queue = job_concurrency_per_queue(
            len(target),
            configured=arc.settings.get("lineup_concurrency"),
            pool_size=getattr(pgdb, "max_size", None),
        )
        if per_queue:
            console.print(
                f"[dim]lineup worker: at most {per_queue} job(s) at a time per queue "
                f"(database pool: {getattr(pgdb, 'max_size', '?')}; set lineup_concurrency to change)[/dim]"
            )
        if sharing_enabled():
            strict = strict_queues()
            console.print(
                "[dim]lineup worker: idle capacity is shared with other queues (lineup_share_idle_workers is on"
                + (f"; strict queues: {', '.join(sorted(strict))}" if strict else "")
                + ")[/dim]"
            )
        try:
            await _consume(target, brokers, per_queue, shutdown_event)
        finally:
            console.print("[dim]lineup worker shutting down...[/dim]")
            await arc.events.uninstall_process_bridge()
            await arc.metrics.stop_exporter()
            arc.tracing.stop_exporter()
            await arc.lineup.stop_reaper()
            for name in target:
                await brokers[name].shutdown()
            await _close_all_capabilities(exclude=frozenset({"lineup"}))

    # No blanket "swallow any exception" wrapper here on purpose (unlike
    # scheduler below) — _resilient_listen already makes the one correct
    # decision at its source (retry if shutdown wasn't requested, return
    # cleanly if it was), so anything that still escapes past it is a
    # genuine, unanticipated bug that should surface loudly, not get
    # hidden behind a debug-level log line the way a real one did before
    # this fix (the exact 5-second-idle-timeout issue this whole change
    # addresses). KeyboardInterrupt is still handled here as a plain
    # fallback for platforms where add_signal_handler isn't supported
    # (contextlib.suppress(NotImplementedError) above) and a bare Ctrl-C
    # raises it directly instead of going through shutdown_event at all.
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(_main())


# Held by exactly one scheduler process per queue-set for as long as it's
# the active dispatcher (redix.lock()'s own background renewal, see
# redix/redix/__init__.py, keeps it alive across the whole process
# lifetime — not just one poll). 15s: generous enough that one missed
# renewal (a GC pause, a transient Redis/Valkey blip) doesn't cost leadership
# outright, short enough that a genuinely crashed leader's replicas take
# over within seconds, not minutes.
_LEADER_LOCK_TIMEOUT_SECONDS = 15.0
#: While Redis is unreachable a scheduler keeps trying: first after 1 s, then doubling up to 10 s.
_REDIS_RETRY_FIRST_SECONDS = 1.0
_REDIS_RETRY_MAX_SECONDS = 10.0


def _leader_lock_name(target: list[str]) -> str:
    """Scoped to the resolved queue set, not global — two scheduler
    processes each polling a DIFFERENT, non-overlapping `--queues` subset
    are legitimately independent and must not serialize behind one
    process-wide lock; two processes polling the SAME set are exactly the
    double-fire risk this exists to prevent."""
    return f"lineup:scheduler:leader:{','.join(sorted(target))}"


async def _run_as_leader(
    lock: Callable[..., Any], lock_name: str, run: Callable[[], Awaitable[None]]
) -> None:
    """Wait for the leader lock, `run()` while holding it, and handle Redis the way a long-lived
    scheduler must:

    * another scheduler holds the lock (redix raises LockError after one lock timeout): stay on
      standby and keep waiting — that is what makes a second scheduler a standby at all. This
      used to end the process, silently, after 15 s;
    * Redis is unreachable, or drops us while leading: say so once, retry with a growing delay
      (1 s up to 10 s) and go back to waiting for the lock. Giving up would only have systemd
      restart the process into the same outage until it marks the unit failed;
    * while leading, the lock's renewal fails (the lock becomes uncertain or lost, redix's
      LockLostError): stop dispatching AT ONCE and go back to contending. Not knowing that we
      still lead is treated like not leading — a second scheduler may have taken over, and two
      leaders fire every cron job twice. A few seconds without dispatching is the cheaper mistake;
    * a stop was requested (SIGINT/SIGTERM): return, whatever releasing the lock raised."""
    console.print(f"[dim]lineup scheduler: waiting to become leader ({lock_name})...[/dim]")
    retry_in = _REDIS_RETRY_FIRST_SECONDS
    standing_by = redis_down = False
    while not _stop_requested.is_set():
        try:
            guard = lock(lock_name, timeout=_LEADER_LOCK_TIMEOUT_SECONDS)
            async with guard as token:
                standing_by = redis_down = False
                retry_in = _REDIS_RETRY_FIRST_SECONDS
                console.print(
                    f"[bold green]lineup scheduler: elected leader[/bold green] "
                    f"(fencing token {token})"
                )
                await guard.run_while_held(run)
            return
        except LockLostError as exc:
            if _stop_requested.is_set():
                return
            standing_by = redis_down = False
            retry_in = _REDIS_RETRY_FIRST_SECONDS
            logger.warning("lineup scheduler lost the leader lock: %s", exc)
            err_console.print(
                f"lineup scheduler: no longer sure it is the leader ({exc}) — stopped dispatching; "
                f"contending for the lock again"
            )
            continue
        except redis_sync.exceptions.RedisError as exc:
            if _stop_requested.is_set():
                return  # e.g. releasing the lock failed while stopping: the stop is what matters
            if isinstance(exc, redis_sync.exceptions.LockError):
                redis_down = False
                retry_in = _REDIS_RETRY_FIRST_SECONDS
                if not standing_by:
                    standing_by = True
                    console.print(
                        "[dim]lineup scheduler: another scheduler is the leader — standing "
                        "by to take over[/dim]"
                    )
                continue
            standing_by = False
            if not redis_down:
                redis_down = True
                logger.warning("lineup scheduler cannot reach Redis: %r", exc)
                err_console.print(
                    f"lineup scheduler: cannot reach Redis ({type(exc).__name__}: {exc}) — "
                    f"retrying every {_REDIS_RETRY_MAX_SECONDS:g}s at most"
                )
            await asyncio.sleep(retry_in)
            retry_in = min(retry_in * 2, _REDIS_RETRY_MAX_SECONDS)


@app.command()
def scheduler(
    queues: str | None = typer.Option(
        None,
        "--queues",
        help="Comma-separated queue names to poll for scheduled jobs. Default: every registered queue.",
    ),
) -> None:
    """Poll every registered queue's cron-labeled tasks and dispatch each
    one at its real next occurrence — never at process startup, never at
    registration time (see lineup/__init__.py's module docstring for why
    this is guaranteed, not just intended: TaskIQ's own is_cron_task_now
    checks the real wall-clock minute against the cron expression on every
    poll, it never treats "just discovered this schedule" as "due").

    Safe to run more than one of these against the same queues: only the
    one holding redix's leader-election lock actually dispatches, and a
    standby takes over automatically if the leader dies (via redix.lock()'s
    own renewal + TTL, docs on _LEADER_LOCK_TIMEOUT_SECONDS above). Without
    redix installed at all, there's no way to coordinate — this still runs,
    but unprotected, and running more than one becomes the caller's own
    responsibility to avoid."""
    _boot()

    async def _main() -> None:
        target = _resolve_queues(queues)
        if not target:
            err_console.print("no lineup queues are registered — nothing to schedule.")
            raise typer.Exit(code=1)
        console.print(f"[bold]lineup scheduler[/bold] polling: {', '.join(target)}")

        brokers = arc.lineup.broker_map()
        loops = []
        for name in target:
            broker = brokers[name]
            broker.is_scheduler_process = True
            sched = TaskiqScheduler(broker=broker, sources=[LabelScheduleSource(broker)])
            for source in sched.sources:
                await source.startup()
            await sched.startup()
            loops.append(SchedulerLoop(sched))
        await _open_all_capabilities(exclude=frozenset({"lineup"}))
        arc.events.install_process_bridge(role="lineup-scheduler")
        arc.metrics.start_exporter(role="lineup-scheduler")
        arc.tracing.start_exporter(role="lineup-scheduler")
        arc.log.set_role("lineup-scheduler")

        async def _dispatch_as_leader() -> None:
            if not hasattr(arc, "redix"):
                console.print(
                    "[yellow]lineup scheduler: redix is not installed — running WITHOUT "
                    "leader election. Do not run more than one scheduler process against "
                    "the same queues, or cron tasks will double-fire.[/yellow]"
                )
                await asyncio.gather(*(loop.run() for loop in loops))
                return

            async def run_loops() -> None:
                await asyncio.gather(*(loop.run() for loop in loops))

            await _run_as_leader(arc.redix.lock, _leader_lock_name(target), run_loops)

        # ONE task spanning both the leader-election wait and the actual
        # dispatch loop — a signal arriving while still waiting to become
        # leader must cancel the wait, not just a dispatch loop that hasn't
        # started yet. Cancellation unwinds through the `async with
        # arc.redix.lock(...)` above exactly like any other exception,
        # which is what releases the lock and stops its renewal loop.
        run_task = asyncio.ensure_future(_dispatch_as_leader())
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, _request_stop(run_task.cancel))

        try:
            await run_task
        except asyncio.CancelledError:
            pass
        finally:
            console.print("[dim]lineup scheduler shutting down...[/dim]")
            await arc.events.uninstall_process_bridge()
            await arc.metrics.stop_exporter()
            arc.tracing.stop_exporter()
            for name in target:
                await brokers[name].shutdown()
            await _close_all_capabilities(exclude=frozenset({"lineup"}))

    _run_swallowing_shutdown_noise(_main())
