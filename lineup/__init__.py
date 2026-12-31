"""
lineup — ARC provider plugin: durable background jobs + cron-style
scheduling, built on TaskIQ with a Redis broker (docs/arc.MD §7 Phase 6.5
follow-up — replaces `arc.relay.enqueue()`'s in-process-only fallback with
a real durable backend, and adds a scheduler that didn't exist at all
before this).

Backend: whatever server `redix_url` points at — a real Redis, or Valkey
(the wire-compatible fork; see redix/__init__.py's own module docstring
for the full reasoning). `taskiq-redis`'s `ListQueueBroker`/`Receiver`,
like `redis-py`, is a RESP client — it neither knows nor cares which of
the two is listening on the other end of the socket. Every "Redis" below
describing the queue/broker's general behavior (the LIST it pops from,
what a worker crash does to an in-flight message) applies identically to
Valkey; literal identifiers (`ListQueueBroker`, `taskiq-redis`,
`redis.asyncio`) keep their real names either way, same as redix's own.

Business plugins are not meant to import this module or call `arc.lineup`
directly — `arc.relay.task(...)`/`arc.relay.register_tasks(...)`/
`arc.relay.enqueue(...)` are the intended surface (docs/arc.MD §3.15),
exactly the same posture already established for `redix` (a plugin calls
`arc.relay.cache_get/cache_set/lock`, never `arc.redix` itself). Relay
reaches for `arc.lineup` internally when it's installed; a plugin that
only ever goes through relay needs no dependency on lineup at all, and
its jobs keep working (just without durability/scheduling) if lineup is
ever removed.

requires=["redix"] — reuses redix's already-resolved connection URL
(kernel.get("redix").url) directly rather than declaring a second,
duplicate `lineup_redis_url` setting. Two independent RESP client
libraries end up talking to the same instance (redix's own `redis.asyncio`
client for cache/lock/pubsub, TaskIQ's own connection pool for the queue
lists) — that's fine, they don't share connections and don't need to; the
one thing that has to match is the URL itself, whichever server it's
actually pointed at.

Multiple named queues, not one global queue: `queue_name` on TaskIQ's own
`ListQueueBroker` maps directly to a distinct list key on that instance,
so "a different type of queue" is just a different string — `@arc.lineup.task
(queue="high")` and `@arc.lineup.task(queue="default")` are two completely
independent lists, consumed by whichever `arc lineup worker --queues=...`
processes choose to listen to them. No fixed enum of queue names is
enforced here — "default"/"high"/"low" below are a suggested convention,
not a hard requirement, same "business declares it, framework doesn't
gatekeep it" posture as SELECT field options elsewhere in this project.

By default a worker runs only the queue(s) it was started for. The setting
`lineup_share_idle_workers` lets an idle worker also run jobs of other queues
(`lineup_strict_queues` names queues that stay strictly separate); see
sharing.py for the rules (home queue first, borrowed jobs share the worker's
own job slots and never use the last one).

Scheduling never fires at registration time. This was an explicit
requirement, not an incidental property: a scheduled job is a TaskIQ task
carrying a `schedule=[{"cron": "..."}]` label (TaskIQ's own
LabelScheduleSource mechanism) — `arc lineup scheduler` polls once a
second and only actually dispatches a task when the real wall-clock
minute matches the cron expression (taskiq.cli.scheduler.run.
is_cron_task_now, backed by `pycron.is_now`). Registering a job (calling
register_tasks() during boot) only ever adds an entry to that check — it
never calls the task itself. A job registered today with a nightly cron
correctly waits for tonight's occurrence (or tomorrow's, if tonight's has
already passed) — never runs the moment the process starts.

Two ways to get a durable job, for two different situations — neither
requires touching this module directly (docs/arc.MD §3.15, `arc.relay` is
the facade for both):
  * **Known ahead of time, or scheduled** — `@arc.relay.task(queue=...,
    cron=...)` in a plugins/<plugin>/tasks/*.py file. Pre-registered at
    boot, so a bad cron string or a duplicate name is a hard error before
    anything runs.
  * **Ad hoc, from anywhere** — `arc.relay.enqueue(some_plain_function,
    queue=..., ...)`, no decorator, no special directory, called from a
    whitelisted function, a hook, wherever. Nothing is pre-registered:
    `enqueue_by_path()` below sends only the function's own
    `(module, qualname)` over the wire (TaskIQ never sends code, only a
    name + arguments), and a worker re-imports the real function fresh when
    the job actually runs. The one real requirement this imposes — `fn`
    has to be a genuine plain, module-level function, not a lambda or a
    closure — is checked immediately, synchronously, at the call site
    (`check_resolvable()`), not discovered later inside a worker.

Call context crosses the process boundary with the job. A durable job runs
in a different process than the one that queued it, so relay's own
`CallContext` contextvar (docs/arc.MD §3.11 — request_id / user / roles)
cannot reach it. Instead the context travels as data: it is stamped onto
the TaskIQ message as `arc_ctx_*` labels at kick time and rebound around
the job on the worker side, so `arc.relay.context()` answers "which
request, which user" identically in both processes, and every `_job_log`
row records `request_id`/`triggered_by`. lineup deliberately treats those
labels as OPAQUE — relay owns both encode and decode (`context_labels()`/
`use_context_labels()`), which keeps the dependency direction right
(relay optionally depends on lineup, never the reverse) and means a new
context field needs no change in this module at all.

Known, deliberate limitation of the broker choice (ListQueueBroker, a
plain list via BRPOP): a message is removed from the list the
instant a worker pops it, before the task finishes running — so a durable
job now survives the *enqueuing* process (Gateway) crashing or restarting
before a worker ever picks it up (the original problem this plugin
exists to fix), but does NOT survive a *worker* crashing mid-task after
having already popped the job (see enqueue()/_reap_and_run_stale below for
how the durable-queue row now covers exactly that gap). taskiq-redis also
ships RedisStreamBroker
(consumer groups, ack/redelivery) for that stronger guarantee — not used
here, to keep the first version simple; swapping the broker class is a
contained, later change if a real need for it shows up (same
"don't build ahead of a real need" posture as everywhere else, docs/
arc.MD §7).
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import inspect
import logging
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable

import pycron
from redis.asyncio import Redis
from redis.exceptions import RedisError
from taskiq import Context, TaskiqDepends
from taskiq_redis import ListQueueBroker

import arc


def _refuse_sync(fn: Any) -> None:
    """A job is awaited. A plain `def` would do its work first, holding up every other job of the worker, and then be
    recorded as failed, with everything it wrote undone. (A lambda is refused, or not, by whoever asked.)"""
    if inspect.isfunction(fn) and fn.__name__ != "<lambda>" and not inspect.iscoroutinefunction(inspect.unwrap(fn)):
        raise TypeError(f"'{fn.__module__}.{fn.__qualname__}' can't be a job: write it as `async def`.")


#: The five parts of a cron expression and the numbers each can have.
_CRON_PARTS = (("minute", 0, 59), ("hour", 0, 23), ("day of the month", 1, 31), ("month", 1, 12), ("day of the week", 0, 6))


def _check_cron(cron: str) -> None:
    """Raises ValueError for a part that can never match. pycron takes any text and just never says "now"."""
    parts = cron.split(" ")
    if len(parts) != len(_CRON_PARTS):
        raise ValueError("it needs five parts with one space between them: minute hour day month weekday")
    for text, (name, low, high) in zip(parts, _CRON_PARTS):

        def number(word: str) -> int:
            word = word.strip().lower()
            for days in (pycron.DAY_NAMES, pycron.DAY_ABBRS) if name == "day of the week" else ():
                if word in days:
                    return days.index(word)
            if not (word.isascii() and word.isdigit()) or not low <= int(word) <= high:
                sunday = " (0 is Sunday)" if name == "day of the week" else ""
                raise ValueError(f"{word!r} is no {name}: use {low} to {high}{sunday}")
            return int(word)

        for one in text.split(","):
            span, slash, step = one.partition("/")
            first, dash, last = span.partition("-")
            if slash and not (step.isascii() and step.isdigit() and int(step)):
                raise ValueError(f"{one!r}: the step after '/' must be a number, 1 or more")
            if slash and span != "*" and not dash:
                raise ValueError(f"{one!r}: write a range before '/', such as {span}-{high}/{step}")
            if span == "*":
                continue
            start = number(first)
            if dash and number(last) < start and (slash or name != "day of the week"):
                raise ValueError(f"{one!r}: the {name} it starts with is after the one it ends with")


def _local_cron_offset() -> str | timedelta:
    """TaskIQ's scheduler evaluates every cron expression against UTC by
    default (`taskiq.cli.scheduler.run.is_cron_task_now` builds `now =
    datetime.now(tz=timezone.utc)` and passes it straight to
    `pycron.is_now()` unless a `cron_offset` label says otherwise) — but
    every cron string declared through `task()` below is documented and
    intended to fire at the SERVER's own local wall-clock time (docs/
    arc.MD §3.15's own worked example: cron "15 18 * * *" annotated
    "local system time IST"), not UTC. Without this, a task registered
    with that cron would actually fire at 18:15 UTC (23:45 IST) instead.

    Resolved from /etc/localtime's own symlink target (e.g. .../zoneinfo/
    Asia/Kolkata -> "Asia/Kolkata") so this tracks whatever zone the
    server is actually configured with, rather than hardcoding one — a
    fixed UTC-offset timedelta (still correct for matching cron fields,
    just not DST-aware) is the fallback if that symlink is missing or
    doesn't resolve under a zoneinfo directory (e.g. non-Linux hosts)."""
    try:
        target = str(Path("/etc/localtime").resolve())
        marker = "zoneinfo/"
        idx = target.find(marker)
        if idx != -1:
            return target[idx + len(marker) :]
    except OSError:
        pass
    return datetime.now().astimezone().utcoffset() or timedelta(0)


CAPABILITY = "lineup"
DEFAULT_QUEUE = "default"
QUEUE_PREFIX = "lineup:"

# How long a claim on a _job_log row (claimed_by/lease_expires_at) is
# honored before another poller treats it as abandoned and re-claims it —
# same reasoning as relay/background_jobs.py's identical constant, applied
# here to lineup's own reaper (_reap_and_run_stale) instead of relay's. A
# genuinely still-running reaped job now has a heartbeat renewing this
# (_heartbeat_job_lease, below) — a lapsed lease past this point means the
# heartbeat itself stopped (a real crash), not merely "the job ran long."
_JOB_LEASE_SECONDS = 60
#: Set on the queue wrapper of a task, pointing at the function the plugin wrote (see _reapable_target).
_ORIGINAL_FN_ATTR = "_arc_original_fn"
# A third of the lease — same margin redix's own _RenewingLock uses.
_LEASE_RENEW_INTERVAL_SECONDS = _JOB_LEASE_SECONDS / 3
_REAP_INTERVAL_SECONDS = 15
WORKER_DIED = "The worker stopped before the job finished."
# A job whose process died this many times before it finished is not started again:
# it may be the job itself that brings the process down.
_MAX_CUT_OFF = 3
GIVEN_UP = f"Given up after {_MAX_CUT_OFF} tries: each time the process died before the job finished."
# How long a worker that is told to stop lets its running jobs finish. What still runs then goes back into its queue.
# Well below the 25 s after which `arc run` kills it (arc/supervision.py; systemd and launchd: 30 s).
STOP_GRACE_SECONDS = 15.0
# A worker says every so often in Redis which queues it takes jobs from. While that is fresh, the jobs of those queues
# are left to the workers. It outlives a restart of the only worker, and ends soon after a worker that died.
ANNOUNCE_SECONDS = 15.0
_ANNOUNCED_FOR_SECONDS = 60
# How many jobs one pass sends to their queue again, and how many waiting messages it reads to find how old they are.
_RESEND_BATCH = 500
_LOOK_AT_MESSAGES = 20

# The next two are the same as relay's (relay/background_jobs.py), which does this for the jobs it runs itself; lineup
# does not import relay. What becomes of a job whose process died, as the SET part of an UPDATE of "_job_log": back in
# the queue, ready at once (a lease that has ended), or failed after too many. $1 is GIVEN_UP. How often is counted in
# the payload.
_CUT_OFF_COUNT = "COALESCE((payload->>'cut_off')::int, 0) + 1"
_PUT_BACK = (
    f"status = CASE WHEN {_CUT_OFF_COUNT} >= {_MAX_CUT_OFF} THEN 'failed' ELSE 'Queued' END, "
    f"error = CASE WHEN {_CUT_OFF_COUNT} >= {_MAX_CUT_OFF} THEN $1 END, "
    f"finished_at = CASE WHEN {_CUT_OFF_COUNT} >= {_MAX_CUT_OFF} THEN now() END, "
    "lease_expires_at = now(), claim_token = NULL, "
    f"payload = jsonb_set(payload, '{{cut_off}}', to_jsonb({_CUT_OFF_COUNT}))"
)
# A job that is cut off because its process is told to stop goes back too, but that is not the job's fault: not counted.
_HAND_BACK = "status = 'Queued', error = NULL, lease_expires_at = now(), claim_token = NULL"
# For a job queued with forget_args=True (arc.relay.enqueue): once it has succeeded ($1 is how it ended), the row no
# longer holds what it was given.
_FORGET_ARGS = "payload = CASE WHEN $1::varchar = 'success' AND payload ? 'forget_args' THEN payload - 'args' - 'kwargs' ELSE payload END"

# arc.relay.RetryLater: back in the queue, but not to be taken before the next of its pauses ($2) is over. No row when
# they are used up. How many were used is counted in the payload.
_RETRIES = "COALESCE((payload->>'retries')::int, 0)"
_RETRY_LATER = (
    "UPDATE \"_job_log\" SET status = 'Queued', error = $1, claim_token = NULL, "
    f"lease_expires_at = now() + make_interval(secs => ($2::float8[])[{_RETRIES} + 1]), "
    f"payload = jsonb_set(payload, '{{retries}}', to_jsonb({_RETRIES} + 1)) "
    f"WHERE id = $3 AND claim_token = $4 AND payload IS NOT NULL AND {_RETRIES} < cardinality($2::float8[]) "
    "RETURNING lease_expires_at"
)
# Which jobs a pass looks at: put back in the queue (above) and due, or queued before $1 without having been started.
_LEFT_WAITING = (
    "executor = 'lineup' AND payload IS NOT NULL AND status = 'Queued' "
    "AND (lease_expires_at < now() OR (lease_expires_at IS NULL AND (queued_at IS NULL OR queued_at < $1)))"
)
# Setting: how long a job may sit in "Queued" before the reaper treats it as
# undelivered. A job waiting its turn in the Redis list (every worker busy)
# is NOT abandoned, and a reaper that took it after a few seconds ran it a
# second time when a worker finally popped the message. 120 s is longer
# than a normal wait and short enough that a job whose kick failed (Redis
# down) still runs promptly through the database.
REQUEUE_GRACE_KEY = "lineup_requeue_grace_seconds"
# The longest one job may run. A job stuck on something outside ARC otherwise keeps its database
# connection for as long as the worker lives; a few of them empty the pool, the jobs' own lease
# renewals can no longer get a connection, and the reaper in every web process then re-runs them.
JOB_TIMEOUT_KEY = "lineup_job_timeout_seconds"
_DEFAULT_JOB_TIMEOUT_SECONDS = 1800
_DEFAULT_REQUEUE_GRACE_SECONDS = 120
# A "Running" row with no lease was written by a worker running code from
# before workers took a lease. Such a row is only reclaimed once it has been
# running this long, since there is nothing else to say it is dead.
_LEGACY_RUNNING_GRACE_SECONDS = 600

logger = logging.getLogger("lineup")


class _Claim:
    """What a worker learned when it tried to claim its `_job_log` row.

    `skip` - another process already owns (or finished) this job; do not run
    it. `token`/`row_id` - set when this worker holds the claim, so it can
    renew the lease and fence its final write. Both unset - the log could
    not be reached; the job runs exactly as it did before claims existed."""

    __slots__ = ("row_id", "skip", "token")

    def __init__(self, *, skip: bool = False, row_id: Any = None, token: str | None = None) -> None:
        self.skip = skip
        self.row_id = row_id
        self.token = token


class PreparedJob:
    """A job ready to go: `row` is its Queued `_job_log` row (`queued_at` is set when it is saved), `kick` sends its message to the worker. Apart, so
    that relay can save the row inside the transaction the job was queued in and send the message after it."""

    __slots__ = ("kick", "queue", "row")

    def __init__(self, row: dict, queue: str, kick: Callable[[], Awaitable[Any]]) -> None:
        self.row = row
        self.queue = queue
        self.kick = kick


class CronValueError(ValueError):
    """Raised at registration time for a malformed cron expression —
    failing fast here beats discovering it only once the scheduler process
    happens to poll it (docs/arc.MD's general "hard error before it gets
    weird" posture, e.g. pgdb's schema validation)."""


class LineupProvider:
    def __init__(self, kernel: Any, redis_url: str, key_prefix: str = "") -> None:
        self._kernel = kernel
        self._redis_url = redis_url
        #: What this project's queues start with in Redis: redix's prefix (two projects may share a server), then ours.
        self._queue_prefix = f"{key_prefix}{QUEUE_PREFIX}"
        self._brokers: dict[str, ListQueueBroker] = {}
        self._tasks: dict[str, Any] = {}
        # task name -> its own time limit from `@arc.relay.task(timeout=...)` (0 = unlimited)
        self._task_timeouts: dict[str, float] = {}
        self._task_queue: dict[str, str] = {}  # task_name -> queue, for enqueue()'s own Queued log row
        # task_name -> (module_path, qualname) of the ORIGINAL, undecorated
        # function a @task(...) wrapped — captured at registration time,
        # before wrapping, because the decorated object itself has no
        # stable importable path of its own. This is what lets a Queued
        # row for a registered task carry a `payload` a reaper can
        # reconstruct and run directly (_reap_and_run_stale), the same way
        # an ad hoc enqueue_by_path() job already can via check_resolvable.
        # A task whose fn doesn't resolve cleanly (a closure — unusual for
        # a module-level @task() declaration, but not impossible) just gets
        # no entry here: its payload stays None, exactly like an
        # enqueue_by_path() call the reaper can't reconstruct either.
        self._task_paths: dict[str, tuple[str, str]] = {}
        self._dispatch_tasks: dict[str, Any] = {}
        self._loading_plugin: str | None = None
        # Claim identity for this process's rows (_job_log.claimed_by) +
        # the reaper poll task started/stopped by open()/close().
        self._worker_id = f"lineup-{uuid.uuid4().hex[:12]}"
        self._reap_task: asyncio.Task | None = None
        self._running: set[asyncio.Task] = set()  # the jobs this process is running now (_execute)
        # Lifecycle: open() starts every broker that exists at that moment,
        # but brokers are created LAZILY (_broker_for) — an ad hoc enqueue
        # to a brand-new queue name after startup creates one that open()
        # never saw. _opened/_started let enqueue_by_path() start such a
        # broker on first use instead of silently relying on taskiq-redis
        # happening to lazy-init its own pool.
        self._opened = False
        self._started: set[str] = set()

    # ------------------------------------------------------------------ #
    # Broker access — one ListQueueBroker per distinct queue name, created
    # lazily the first time anything touches that queue (a `task()`
    # declaration, an `enqueue_by_path()` call, or an operator explicitly
    # asking a worker/scheduler to listen on it, `ensure_queue()` below).
    #
    # Every NEW broker immediately gets its generic dispatch task
    # registered too (_register_dispatch_task) — not just when
    # enqueue_by_path() happens to be the thing that created it. This
    # matters for a real reason, found by testing: an ad hoc job's message
    # only names a task ("lineup._dispatch.<queue>"), never carries the
    # function itself, so a WORKER process — which does its own,
    # completely separate arc.boot() and only ever knows about a queue
    # because ITS OWN boot happened to touch it — needs that same
    # dispatch task registered in ITS OWN process before it can run
    # anything sent to that queue. Registering it unconditionally,
    # whenever any process creates that broker at all, guarantees every
    # process that boots and touches a queue (enqueuer, worker, or
    # scheduler) ends up with an identical registration, regardless of
    # which one happens to run first.
    # ------------------------------------------------------------------ #
    def _broker_for(self, queue: str) -> ListQueueBroker:
        if queue not in self._brokers:
            broker = ListQueueBroker(url=self._redis_url, queue_name=f"{self._queue_prefix}{queue}")
            self._brokers[queue] = broker
            self._register_dispatch_task(broker, queue)
        return self._brokers[queue]

    def ensure_queue(self, queue: str) -> None:
        """Creates the broker (+ its dispatch task) for `queue` if nothing
        has touched it yet in this process — for a purely ad hoc queue
        name that no `@arc.relay.task(...)` anywhere ever declared (only
        ever used via `enqueue(fn, queue="...")` calls), nothing during a
        worker's own boot would otherwise create it, since boot only
        registers pre-declared tasks. `arc lineup worker --queues=...`
        calls this for every queue an operator explicitly asks it to
        listen on, exactly so that case works too."""
        self._broker_for(queue)

    def queues(self) -> list[str]:
        return sorted(self._brokers.keys())

    def broker_map(self) -> dict[str, ListQueueBroker]:
        return dict(self._brokers)

    def scheduled_tasks(self) -> list[dict]:
        """Every task currently carrying a cron schedule, across every
        queue — the exact same live config `arc lineup scheduler`'s own
        `LabelScheduleSource` reads from (§3.15), surfaced here purely for
        introspection (admin's Scheduled Jobs listing). No persistence —
        this is "what's configured right now," not history; `_job_log`
        (relay's own table) is where history lives."""
        out: list[dict] = []
        for queue, broker in self._brokers.items():
            for name, task in broker.get_all_tasks().items():
                for sched in task.labels.get("schedule", []):
                    if "cron" in sched:
                        out.append({"task_name": name, "queue": queue, "cron": sched["cron"]})
        return out

    # ------------------------------------------------------------------ #
    # Task registration — internal power-source surface, not the intended
    # dev-facing API. Business plugins should call arc.relay.task(...)/
    # arc.relay.register_tasks(...) instead (docs/arc.MD §3.15) — relay is
    # the facade every plugin writes against, the same posture already
    # established for cache_get/cache_set/lock (redix): relay delegates
    # here automatically when lineup is installed, and a plugin never
    # needs to know or declare a dependency on lineup itself to use it.
    # register_tasks()/task() below stay public (relay's own
    # implementation calls straight through to them, and direct use is
    # never actually wrong) — just not what a plugins/<plugin>/tasks/*.py
    # file should reach for first.
    #
    # Same directory-loading pattern relay.register_hooks()/register_api()
    # use (import each file under a deterministic synthetic module name,
    # tracking which plugin is "currently loading" so a decorator used
    # inside the file can attribute itself correctly).
    # ------------------------------------------------------------------ #
    def register_tasks(self, tasks_dir: str | Path) -> None:
        tasks_dir = Path(tasks_dir)
        if not tasks_dir.exists():
            return
        plugin = self._kernel.current_plugin() or "<direct>"
        for path in sorted(tasks_dir.glob("*.py")):
            self._loading_plugin = plugin
            try:
                module_name = f"_arc_lineup_tasks_{plugin}_{path.stem}"
                spec = importlib.util.spec_from_file_location(module_name, path)
                module = importlib.util.module_from_spec(spec)
                sys.modules[module_name] = module
                spec.loader.exec_module(module)
            finally:
                self._loading_plugin = None

    def _job_timeout_for(self, task_name: str) -> float | None:
        """The time limit for one job: the task's own `timeout=` if it declared one, else the
        `lineup_job_timeout_seconds` setting. None = no limit. An unusable setting falls back to
        the default, so the runner keeps working whatever someone typed into settings."""
        value: Any = self._task_timeouts.get(task_name)
        if value is None:
            try:
                value = float(self._kernel.settings.get(JOB_TIMEOUT_KEY))
            except (TypeError, ValueError, KeyError):
                value = float(_DEFAULT_JOB_TIMEOUT_SECONDS)
            if value < 0:
                value = float(_DEFAULT_JOB_TIMEOUT_SECONDS)
        return float(value) or None

    async def _run_with_deadline(self, task_name: str, call: Callable[[], Awaitable[Any]]) -> Any:
        """Runs `call()` as one transaction (all of the job's arc.relay writes, or none), under the job's time limit. On expiry the job is cancelled, which makes
        every `async with arc.pgdb.acquire()` inside it hand its connection back, and TimeoutError
        is raised saying why (it becomes the job's recorded error)."""
        limit = self._job_timeout_for(task_name)
        in_transaction = getattr(self._relay(), "run_in_transaction", None)
        run = call if in_transaction is None else lambda: in_transaction(call)
        if limit is None:
            return await run()
        deadline = asyncio.timeout(limit)
        try:
            async with deadline:
                return await run()
        except TimeoutError:
            if not deadline.expired():
                raise  # the job's own timeout, not ours
            raise TimeoutError(f"job ran longer than {limit:g}s and was cancelled") from None

    def task(
        self, *, queue: str = DEFAULT_QUEUE, cron: str | None = None, timeout: float | None = None
    ) -> Callable[[Callable[..., Awaitable[Any]]], Any]:
        """Prefer `arc.relay.task(...)` in plugin code (docs/arc.MD §3.15)
        — this is what it delegates to when lineup is installed, exposed
        directly here mainly for lineup's own CLI/tests.

        `@arc.lineup.task(queue="default")` — a durable, on-demand job,
        dispatched via `arc.lineup.enqueue(fn, ...)` (or, via relay,
        `arc.relay.enqueue(fn, ...)`).

        `@arc.lineup.task(queue="default", cron="0 23 * * *")` — the same,
        plus a cron schedule (`arc lineup scheduler` fires it automatically;
        it's still independently callable via `enqueue()` too, e.g. "run
        the nightly job right now" from an admin action). The cron string
        is validated immediately, not left to fail silently the first time
        the scheduler polls it.

        `timeout=` is this task's own time limit in seconds, instead of the
        `lineup_job_timeout_seconds` setting (0 = this task may run without
        limit). A job that goes over is cancelled and recorded as failed."""

        def decorator(fn: Callable[..., Awaitable[Any]]) -> Any:
            plugin = self._loading_plugin or self._kernel.current_plugin() or "<direct>"
            task_name = f"{plugin}.{fn.__name__}"
            if task_name in self._tasks:
                raise RuntimeError(f"lineup task '{task_name}' is already registered.")
            _refuse_sync(fn)
            if timeout is not None:
                if timeout < 0:
                    raise ValueError(f"lineup task '{task_name}': timeout must be 0 or more seconds, got {timeout!r}")
                self._task_timeouts[task_name] = float(timeout)

            # Captured off the ORIGINAL fn, before `wrapped` below replaces
            # it — see _task_paths' own docstring in __init__.
            fn_qualname = getattr(fn, "__qualname__", "")
            if fn_qualname and "<locals>" not in fn_qualname:
                self._task_paths[task_name] = (fn.__module__, fn_qualname)

            labels: dict[str, Any] = {}
            if cron is not None:
                try:
                    _check_cron(cron)
                    pycron.is_now(cron, arc.tz.utcnow())
                except ValueError as exc:
                    raise CronValueError(
                        f"lineup task '{task_name}': invalid cron expression {cron!r} — {exc}"
                    ) from exc
                # Registering this label is the ENTIRE effect of `cron=`.
                # It does not call fn, schedule an immediate run, or touch
                # the broker's queue in any way — it only becomes visible
                # to arc.lineup.run_scheduler()'s LabelScheduleSource,
                # which fires it at its real next occurrence, never before.
                labels["schedule"] = [{"cron": cron, "cron_offset": _local_cron_offset()}]

            # `context: Context = TaskiqDepends()` is TaskIQ's own DI
            # mechanism (the same one FastAPI's Depends() is modeled on) —
            # deliberately NOT wrapped with functools.wraps(fn), since that
            # would copy fn's own __annotations__ onto this wrapper and
            # silently erase the `context` parameter TaskIQ needs to see to
            # inject it at all. `context.message.labels` is the ONLY place
            # that reveals whether THIS SPECIFIC invocation came from `arc
            # lineup scheduler` (which stamps a `schedule_id` label on
            # every kick, verified directly: a plain .kiq() call carries no
            # such label, an AsyncKicker(...).with_labels(schedule_id=...)
            # kick — exactly what TaskiqScheduler.on_ready does — does) or
            # from a normal enqueue() — the task's own STATIC `schedule`
            # label only says "this task CAN be scheduled," not "this run
            # WAS."
            async def wrapped(*args: Any, context: Context = TaskiqDepends(), **kwargs: Any) -> Any:
                started_at = arc.tz.utcnow()
                labels = self._with_actor(context.message.labels, task_name)
                job_type = "Scheduler" if labels.get("schedule_id") else "Task"
                request_id, triggered_by = self._context_from(labels)
                # Claim the row before running, or add it for a run the
                # scheduler started (see _claim_for_run). A row that is
                # already Running/finished means another process has the job
                # (the reaper, or a duplicate delivery): this one must not
                # run it.
                claim = await self._claim_for_run(
                    task_id=context.message.task_id,
                    task_name=task_name,
                    queue=queue,
                    job_type=job_type,
                    queued_by=plugin,
                    started_at=started_at,
                    request_id=request_id,
                    triggered_by=triggered_by,
                )
                if claim.skip:
                    logger.warning(
                        f"skipping {task_name} (task_id={context.message.task_id}): "
                        f"already claimed or finished by another process"
                    )
                    return None

                async def run() -> Any:
                    # The job runs with the same call context the process
                    # that queued it had — so arc.relay.context() inside a
                    # durable job answers "which request, which user" just
                    # like it does in the process that enqueued it.
                    with self._bind_context(labels):
                        return await self._run_with_deadline(task_name, lambda: fn(*args, **kwargs))

                return await self._execute(
                    claim,
                    run,
                    task_id=context.message.task_id,
                    task_name=task_name,
                    queue=queue,
                    job_type=job_type,
                    queued_by=plugin,
                    started_at=started_at,
                    request_id=request_id,
                    triggered_by=triggered_by,
                )

            setattr(wrapped, _ORIGINAL_FN_ATTR, fn)
            broker = self._broker_for(queue)
            decorated = broker.task(task_name=task_name, **labels)(wrapped)
            self._tasks[task_name] = decorated
            self._task_queue[task_name] = queue
            return decorated

        return decorator

    # ------------------------------------------------------------------ #
    # _job_log lifecycle — Queued -> Running -> success/failed/cancelled. `_job_log`
    # is owned by `relay` (docs/arc.MD §3.11/§3.15) — lineup just writes
    # into it, the same way any plugin can touch a table it doesn't own
    # without needing to own its schema (ownership only matters for
    # migration/diffing, §3.9). Every write here is best-effort: a DB
    # hiccup logging a job must never mask the real job's own outcome.
    #
    # One row per job, updated in place across its lifetime — matched by
    # `task_id` (TaskIQ's own id, stamped on the message at kick time,
    # readable both from what .kiq() returns and from context.message on
    # the worker side). _log_job_queued (called from enqueue()/
    # enqueue_by_path(), the producer side — BEFORE any worker has touched
    # the job) inserts the row; _claim_for_run and _log_job_finished
    # (both called from the dispatch wrappers below, the CONSUMER side)
    # update that same row by task_id rather than inserting a fresh one,
    # so the Execution Log shows one job's whole life as one row
    # transitioning states, not three disconnected entries.
    #
    # A Scheduler-fired cron job never goes through enqueue()/
    # enqueue_by_path() at all (it fires via TaskIQ's own internal
    # scheduler loop), so it never gets a Queued row: _claim_for_run adds
    # its row, as Running, when it starts. Such a row has no payload. If the
    # worker dies it is marked failed (_fail_abandoned_runs), not run again:
    # the next scheduled run does the work. The in-process fallback (no lineup
    # installed) is untouched too — relay's own enqueue() fallback writes
    # `_job_log` itself, independently of this file, and a job there runs
    # essentially instantly (asyncio.create_task, no real queue), so
    # there's no meaningful "queued and waiting" period to show anyway.
    # ------------------------------------------------------------------ #
    async def _log_job_queued(self, row: dict) -> None:
        """`payload`, when present, is what makes this row durable — see
        dispatch_job() below, which writes it BEFORE ever
        touching Redis/Valkey, and _reap_and_run_stale, which reconstructs and
        runs a job from `payload` alone if nothing ever picks it up off
        Redis/Valkey. None (a task whose original fn wasn't cleanly resolvable,
        docs on _task_paths) means this row is observability-only, exactly
        as every _job_log row was before durability existed — the insert
        itself already best-effort (a DB hiccup here must not be treated
        as "the job never got queued," only logged): if `payload` happens
        to contain something that can't survive a JSONB round trip, this
        whole insert fails the same way any other DB hiccup would, and the
        job still dispatches normally over Redis/Valkey right after — no
        durability for that one call, no other change in behavior either."""
        try:
            await arc.pgdb.insert("_job_log", {**row, "queued_at": arc.tz.utcnow()})
        except Exception as exc:
            logger.error(f"failed to write Queued _job_log row for {row['task_name']}: {exc}")

    async def _claim_for_run(
        self,
        *,
        task_id: str,
        task_name: str,
        queue: str,
        job_type: str,
        queued_by: str | None,
        started_at: datetime,
        request_id: str | None = None,
        triggered_by: str | None = None,
    ) -> _Claim:
        """The worker-side start of a job: claim the job's `_job_log` row
        before running it, in ONE statement.

        `UPDATE ... WHERE task_id = $x AND status = 'Queued'` is the claim.
        Whoever's update matches runs the job; a process whose update
        matches nothing finds the row already Running/finished (the reaper
        ran it, or this message was delivered twice) and must not run it
        again. The claim carries a lease and a token, so while the job runs
        a heartbeat keeps the lease alive and the reaper can tell a job that
        is still running from one whose worker died.

        No row at all (a Scheduler-fired job never went through enqueue(),
        or the Queued insert failed): one is added here, already claimed, so
        that a job whose worker dies does not vanish. A database error here is
        logged and lets the job run - the log must never decide whether work
        happens.
        """
        token = uuid.uuid4().hex
        lease_until = arc.tz.add(seconds=_JOB_LEASE_SECONDS, base=started_at)
        try:
            async with arc.pgdb.acquire() as conn:
                row_id = await conn.fetchval(
                    'UPDATE "_job_log" SET status = $1, claimed_by = $2, claim_token = $3, '
                    "lease_expires_at = $4, started_at = $5, error = NULL "
                    "WHERE task_id = $6 AND status = $7 RETURNING id",
                    "Running",
                    self._worker_id,
                    token,
                    lease_until,
                    started_at,
                    task_id,
                    "Queued",
                )
                if row_id is not None:
                    return _Claim(row_id=row_id, token=token)
                already_logged = await conn.fetchval(
                    'SELECT 1 FROM "_job_log" WHERE task_id = $1 LIMIT 1', task_id
                )
                if already_logged is not None:
                    return _Claim(skip=True)
                row = await arc.pgdb.insert(
                    "_job_log",
                    {
                        "task_id": task_id,
                        "task_name": task_name,
                        "queue": queue,
                        "executor": "lineup",
                        "job_type": job_type,
                        "queued_by": queued_by,
                        "status": "Running",
                        "started_at": started_at,
                        "claimed_by": self._worker_id,
                        "claim_token": token,
                        "lease_expires_at": lease_until,
                        "request_id": request_id,
                        "triggered_by": triggered_by,
                    },
                    conn=conn,
                )
                return _Claim(row_id=row["id"], token=token)
        except Exception as exc:
            logger.error(f"failed to claim _job_log row for task_id {task_id}: {exc}")
            return _Claim()

    def _start_heartbeat(self, claim: _Claim) -> asyncio.Task | None:
        if claim.token is None:
            return None
        return asyncio.create_task(self._heartbeat_job_lease(claim.row_id, claim.token))

    @staticmethod
    async def _stop_heartbeat(heartbeat: asyncio.Task | None) -> None:
        if heartbeat is None:
            return
        heartbeat.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await heartbeat

    async def _execute(self, claim: _Claim, run: Callable[[], Awaitable[Any]], *, kind: str | None = None, **about: Any) -> Any:
        """Runs a job this process has claimed, and records on its row how it ended:

          * it returned, or it raised: `success`, or `failed` with the error, which is raised again;
          * it raised arc.relay.RetryLater and has a pause left: back in its queue until that is over;
          * this process is stopping and cancelled it: back in its queue, for another worker or this one once it is
            back. Without a payload to run it from (a run the scheduler started): `cancelled`.

        `about` is what _log_job_finished() writes besides the outcome."""
        me = asyncio.current_task()
        self._running.add(me)
        heartbeat = self._start_heartbeat(claim)
        result, ended_by = None, None
        try:
            result = await run()
        except BaseException as exc:  # noqa: BLE001 - raised again below, once the row says how it ended
            ended_by = exc
        finally:
            self._running.discard(me)  # from here on stop_jobs() must not cancel it: the job itself is over
        await self._stop_heartbeat(heartbeat)
        if ended_by is None:
            await self._log_job_finished(status="success", error=None, claim_token=claim.token, **about)
            return result
        if isinstance(ended_by, asyncio.CancelledError):
            # cancelling(): somebody stopped this job. A job can also raise the error itself, by waiting for
            # something that was cancelled; run again it would only do the same.
            if not (me.cancelling() and await self._hand_back(claim)):
                await self._log_job_finished(
                    status="cancelled", error="job was cancelled (worker shutdown)", claim_token=claim.token, **about
                )
        elif getattr(ended_by, "retry_after", None) and await self._retry_later(claim, ended_by, about["task_name"]):
            return None  # it runs again later; nothing has failed yet
        else:
            arc.errors.capture(
                ended_by, source="lineup", job=about["task_name"], queue=about["queue"], kind=kind or about["job_type"]
            )
            await self._log_job_finished(
                status="failed", error=f"{type(ended_by).__name__}: {ended_by}", claim_token=claim.token, **about
            )
        raise ended_by

    async def _hand_back(self, claim: _Claim) -> bool:
        """Puts a job this process may not finish back into its queue. False when it can't be run again."""
        if claim.token is None:
            return False
        try:
            async with arc.pgdb.acquire() as conn:
                row_id = await conn.fetchval(
                    f'UPDATE "_job_log" SET {_HAND_BACK} WHERE id = $1 AND claim_token = $2 AND payload IS NOT NULL RETURNING id',
                    claim.row_id,
                    claim.token,
                )
        except Exception as exc:  # noqa: BLE001 - the row still says Running; it is put back when its lease ends
            logger.error(f"could not put job {claim.row_id} back in its queue: {exc}")
            return True
        return row_id is not None

    async def _retry_later(self, claim: _Claim, asked: BaseException, task_name: str) -> bool:
        """Puts the job back until its next pause is over. False when it has none left, or can't be run again."""
        if claim.token is None:
            return False
        try:
            async with arc.pgdb.acquire() as conn:
                again_at = await conn.fetchval(_RETRY_LATER, str(asked), list(asked.retry_after), claim.row_id, claim.token)
        except Exception as exc:  # noqa: BLE001 - then it is recorded as failed
            logger.error(f"could not put job {claim.row_id} back for later: {exc}")
            return False
        if again_at is not None:
            logger.warning(f"{task_name} runs again at {again_at:%H:%M:%S} UTC: {asked}")
        return again_at is not None

    async def stop_jobs(self, grace: float) -> None:
        """For a worker that is told to stop: waits at most `grace` seconds for the running jobs to end, then cancels
        the rest, each of which goes back into its queue (_execute)."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + grace
        while self._running and (left := deadline - loop.time()) > 0:
            await asyncio.wait(set(self._running), timeout=left)
        late = set(self._running)
        if late:
            logger.warning(f"{len(late)} job(s) did not finish within {grace:g}s of the stop: they go back into their queue")
            for job in late:
                job.cancel()
            await asyncio.wait(late, timeout=5)

    async def _log_job_finished(
        self,
        *,
        task_id: str,
        task_name: str,
        queue: str,
        job_type: str,
        queued_by: str | None,
        status: str,
        error: str | None,
        started_at: datetime,
        finished_at: datetime | None = None,
        request_id: str | None = None,
        triggered_by: str | None = None,
        claim_token: str | None = None,
    ) -> None:
        """`claim_token`, when this worker claimed the row (_claim_for_run),
        fences the write: the update only lands while the row still carries
        that token. If the lease lapsed and the reaper took the job over,
        this worker's result must not overwrite the one now running, and the
        fallback insert below must not add a second row for the job."""
        finished_at = finished_at or arc.tz.utcnow()
        duration_ms = int((finished_at - started_at).total_seconds() * 1000)
        try:
            if claim_token is not None:
                async with arc.pgdb.acquire() as conn:
                    updated = await conn.fetchval(
                        'UPDATE "_job_log" SET status = $1, error = $2, finished_at = $3, '
                        f"duration_ms = $4, {_FORGET_ARGS} WHERE task_id = $5 AND claim_token = $6 RETURNING id",
                        status,
                        error,
                        finished_at,
                        duration_ms,
                        task_id,
                        claim_token,
                    )
                if updated is None:
                    logger.warning(
                        f"{task_name} (task_id={task_id}) finished ({status}) but its claim was "
                        f"taken over by another process - not overwriting that process's result"
                    )
                return
            async with arc.pgdb.acquire() as conn:
                result = await conn.execute(
                    'UPDATE "_job_log" SET status = $1, error = $2, started_at = $3, '
                    f"finished_at = $4, duration_ms = $5, {_FORGET_ARGS} WHERE task_id = $6",
                    status,
                    error,
                    started_at,
                    finished_at,
                    duration_ms,
                    task_id,
                )
            if result.endswith(" 0"):
                # No row to update: the database could not be reached when
                # the job started (_claim_for_run). Add it now.
                await arc.pgdb.insert(
                    "_job_log",
                    {
                        "task_id": task_id,
                        "task_name": task_name,
                        "queue": queue,
                        "executor": "lineup",
                        "job_type": job_type,
                        "queued_by": queued_by,
                        "status": status,
                        "error": error,
                        "started_at": started_at,
                        "finished_at": finished_at,
                        "duration_ms": duration_ms,
                        # Which request queued this job, and as whom — read
                        # off the message labels the enqueuing PROCESS
                        # stamped, so the trail survives that process being
                        # long gone.
                        "request_id": request_id,
                        "triggered_by": triggered_by,
                    },
                )
        except Exception as exc:
            logger.error(f"failed to write _job_log row for {task_name}: {exc}")

    # ------------------------------------------------------------------ #
    # Call-context propagation across the process boundary (docs/arc.MD
    # §3.11's CallContext). A durable job runs in a DIFFERENT process than
    # the one that queued it, so relay's contextvar cannot reach it — the
    # context travels as message labels instead: stamped on the kick here,
    # rebound around the job on the worker side.
    #
    # lineup deliberately knows NOTHING about what is in those labels. It
    # asks relay to encode them, moves an opaque dict of strings, and asks
    # relay to decode them again. That keeps the dependency direction
    # correct — relay optionally depends on lineup, never the reverse, so
    # importing relay from here would be backwards — and means a future
    # field on CallContext needs no edit in this file at all.
    #
    # The kernel lookup is lazy, PER CALL, for the same reason gateway's
    # identity_middleware looks up authn per request rather than once at
    # construction: arc's resolver only orders HARD requires strictly
    # (§3.1), and lineup does not require relay at all, so a boot-time
    # capture could easily miss it.
    # ------------------------------------------------------------------ #
    def _relay(self) -> Any | None:
        return self._kernel.get("relay") if self._kernel.has("relay") else None

    def _context_labels(self) -> dict[str, str]:
        """The ambient call context, encoded for the wire — `{}` when relay
        isn't installed, is too old to know about this, or there simply is
        no context (a CLI run, a scheduled job with no originating
        request). Never raises: failing to attach provenance metadata must
        not stop a job from being queued."""
        relay = self._relay()
        encode = getattr(relay, "context_labels", None)
        if not callable(encode):
            return {}
        try:
            return encode() or {}
        except Exception as exc:  # noqa: BLE001 - provenance must never block dispatch
            logger.warning(f"could not encode call context for dispatch: {exc}")
            return {}

    def _bind_context(self, labels: Any):
        """Rebind the call context a job was queued with, for the duration
        of that job — the worker-side counterpart of _context_labels().
        Falls back to a no-op context manager when relay isn't installed or
        the labels can't be read, so a job always runs either way."""
        relay = self._relay()
        decode = getattr(relay, "use_context_labels", None)
        if not callable(decode):
            return contextlib.nullcontext()
        try:
            return decode(labels)
        except Exception as exc:  # noqa: BLE001 - provenance must never break the job
            logger.warning(f"could not restore call context for job: {exc}")
            return contextlib.nullcontext()

    @staticmethod
    def _caller_labels(labels: Any) -> dict[str, str]:
        """The part of the message labels that says who queued the job, kept on its `_job_log` row so that a
        run off the row alone has the same caller."""
        return {k: v for k, v in (labels or {}).items() if k.startswith("arc_ctx_")}

    @staticmethod
    def _with_actor(labels: Any, task_name: str) -> dict:
        """`labels`, plus an `arc_ctx_actor` naming this job when it carries no user or actor of its own: a
        scheduler-fired run is `cron:<task>`, anything else `job:<task>`. Without it, a write the job makes
        would be recorded as whoever started this worker process."""
        labels = dict(labels or {})
        if not labels.get("arc_ctx_user") and not labels.get("arc_ctx_actor"):
            labels["arc_ctx_actor"] = f"{'cron' if labels.get('schedule_id') else 'job'}:{task_name}"
        return labels

    @staticmethod
    def _context_from(labels: Any) -> tuple[str | None, str | None]:
        """(request_id, triggered_by) straight off the message labels, for
        the `_job_log` row — read directly rather than through relay's
        contextvar so the log line is still correct when relay isn't
        installed at all."""
        labels = labels or {}
        who = labels.get("arc_ctx_username") or labels.get("arc_ctx_user") or labels.get("arc_ctx_actor")
        return labels.get("arc_ctx_request_id"), who  # the same order as arc.relay.actor()

    def tasks(self) -> dict[str, Any]:
        """Every registered task, keyed by its `{plugin}.{fn.__name__}`
        name — the introspection counterpart to relay.whitelisted(). The
        only correct way to get a real task object outside the plugin that
        defined it: a plain `from some_plugin.tasks.x import y` re-imports
        the file under Python's normal module-cache key instead of the
        synthetic one register_tasks() used, silently creating a SECOND,
        disconnected task registration under task_name "<direct>.y" (no
        self._loading_plugin set, since that import didn't go through
        register_tasks() at all) — found exactly this way while verifying
        this plugin against a real boot."""
        return dict(self._tasks)

    def is_task(self, fn: Any) -> bool:
        """Whether `fn` is something `.enqueue()` can actually dispatch —
        i.e. the object `@arc.lineup.task(...)` returned, not the original
        plain function. Used by relay's enqueue() upgrade path (docs/
        arc.MD §3.11/§3.14) to decide whether a call can go durable."""
        return fn in self._tasks.values()

    def registered(self, task_name: str) -> Any | None:
        """The declared task of that name (as scheduled_tasks() lists it), for arc.relay.enqueue(). None if there is none."""
        return self._tasks.get(task_name)

    @staticmethod
    def original(fn: Any) -> Any:
        """The function a plugin wrote, for a declared task; anything else is returned as it is. The task itself can
        only be called by a worker."""
        return getattr(getattr(fn, "original_func", None), _ORIGINAL_FN_ATTR, fn)

    async def enqueue(self, fn: Any, *args: Any, **kwargs: Any) -> None:
        """`fn` must already be `@arc.lineup.task(...)`-decorated — a plain
        function can't be dispatched to a worker in a different process at
        all (there'd be nothing for that process to import and run), so
        this raises immediately rather than silently doing something
        weaker."""
        if not self.is_task(fn):
            name = getattr(fn, "__name__", repr(fn))
            raise TypeError(
                f"'{name}' is not a registered lineup task — decorate it with "
                f"@arc.lineup.task(...) in a plugins/<plugin>/tasks/*.py file "
                f"loaded via register_tasks() first, or use enqueue_by_path()/"
                f"arc.relay.enqueue() for a plain function instead."
            )
        await self.dispatch_job(self.prepare_job(fn, args, kwargs))

    def prepare_job(
        self, fn: Any, args: tuple, kwargs: dict, *, queue: str = DEFAULT_QUEUE, forget_args: bool = False
    ) -> PreparedJob:
        """Everything about a job that is decided when it is queued: its `_job_log` row and the message that
        will wake a worker. Neither is written or sent yet; dispatch_job() does that.

        A declared task goes to its own queue; any other function goes to `queue` and must be one a worker can
        import again (check_resolvable() raises TypeError here if not).

        Durability (docs/"Missing Failure-Mode Audits", items 15/19): the row carries a payload the job can be
        rebuilt from (always, for a plain function; for a task, when its original function resolved cleanly at
        registration, _task_paths), and is saved BEFORE Redis/Valkey is touched, under a task_id WE choose
        (AsyncKicker.with_task_id). A kick that then fails loses nothing: _reap_and_run_stale runs the job
        from its row on a later pass, without needing Redis/Valkey at all."""
        labels = self._context_labels()
        request_id, triggered_by = self._context_from(labels)
        task_id = str(uuid.uuid4())
        if self.is_task(fn):
            queue = self._task_queue.get(fn.task_name, DEFAULT_QUEUE)
            task_name, reference = fn.task_name, self._task_paths.get(fn.task_name)
        else:
            reference = self.check_resolvable(fn)
            task_name = ".".join(reference)
        kick = self._message(task_id, task_name, queue, reference, args, kwargs, labels)
        row = {
            "task_id": task_id,
            "task_name": task_name,
            "queue": queue,
            "executor": "lineup",
            "job_type": "Task",
            "queued_by": task_name.split(".")[0] or None,
            "status": "Queued",
            "request_id": request_id,
            "triggered_by": triggered_by,
            "payload": (
                {
                    "module": reference[0],
                    "qualname": reference[1],
                    "args": list(args),
                    "kwargs": kwargs,
                    "context": self._caller_labels(labels),  # for a run off the row alone, see _row_labels()
                }
                if reference is not None
                else None
            ),
        }
        if forget_args and row["payload"] is not None:
            row["payload"]["forget_args"] = True
        return PreparedJob(row, queue, kick)

    def _message(
        self, task_id: str, task_name: str, queue: str, reference: tuple[str, str] | None, args: Any, kwargs: dict, labels: dict
    ) -> Callable[[], Awaitable[None]]:
        """What sends the message that makes a worker of the queue run the job. A declared task has a message of its
        own; any other function goes through the queue's generic one, by its module and name."""
        if task_name in self._tasks and reference in (None, self._task_paths.get(task_name)):
            make_kicker, message_args, message_kwargs = self._tasks[task_name].kicker, args, kwargs
        else:
            self._broker_for(queue)  # ensures the dispatch task below actually exists
            make_kicker = self._dispatch_tasks[queue].kicker
            message_args, message_kwargs = (*reference, list(args), kwargs), {}

        async def kick() -> None:
            kicker = make_kicker().with_task_id(task_id)
            # .with_labels(...) rather than a plain .kiq(): this is
            # TaskIQ's own supported way to attach PER-KICK labels (the same
            # mechanism its scheduler uses to stamp schedule_id), as opposed
            # to the STATIC labels declared once at broker.task() time.
            if labels:
                kicker = kicker.with_labels(**labels)
            try:
                await kicker.kiq(*message_args, **message_kwargs)
            except Exception as exc:  # noqa: BLE001 - the row is already durable; see docstring above
                logger.warning(
                    f"lineup kick failed for {task_name} (task_id={task_id}): {exc} — "
                    f"job remains durably queued, the reaper will pick it up"
                )

        return kick

    async def dispatch_job(self, job: PreparedJob, *, stored: bool = False) -> None:
        """Saves the job's row, unless the transaction it was queued in already did (`stored`), then wakes a
        worker."""
        if not stored:
            await self._log_job_queued(job.row)
        await self._ensure_started(
            job.queue
        )  # a queue first touched after open() still gets a real startup()
        await job.kick()

    # ------------------------------------------------------------------ #
    # Ad hoc dispatch — no @task decoration, no tasks/ directory. Only the
    # function's own (module, qualname) crosses the wire, never the function
    # itself (TaskIQ sends a task NAME + arguments, always) — a worker
    # re-imports the real object fresh when the job runs, on its own side.
    # ------------------------------------------------------------------ #
    def check_resolvable(self, fn: Any) -> tuple[str, str]:
        """Validates `fn` can actually be found again by a DIFFERENT
        process later — raises TypeError immediately if not, rather than
        letting a bad reference surface only once a worker tries and fails
        to run it (the same "fail fast, before it gets weird" posture used
        everywhere else in this project, e.g. pgdb's schema validation).

        Rejects: a lambda (no stable name); a closure/nested function
        (`__qualname__` contains "<locals>" — there's no path to it from
        module scope at all); and anything that doesn't resolve back to
        the EXACT SAME object at its own declared module + qualname (a
        name that was reassigned after definition, or a decorator that
        wrapped it without `functools.wraps`)."""
        _refuse_sync(fn)
        name = getattr(fn, "__name__", None)
        qualname = getattr(fn, "__qualname__", None)
        module_path = getattr(fn, "__module__", None)

        if name == "<lambda>":
            raise TypeError(
                "can't enqueue a lambda — it has no stable, importable name a worker "
                "process could resolve later. Give it a real module-level def instead."
            )
        if not qualname or not module_path:
            raise TypeError(
                f"{fn!r} has no __module__/__qualname__ — not a plain importable function."
            )
        if "<locals>" in qualname:
            raise TypeError(
                f"'{qualname}' is defined inside another function (a closure) — it has no path "
                f"a worker process can import later. Move it to module level."
            )

        module = sys.modules.get(module_path)
        if module is None:
            try:
                module = importlib.import_module(module_path)
            except ImportError as exc:
                raise TypeError(f"'{module_path}' is not importable — {exc}") from exc

        resolved: Any = module
        try:
            for part in qualname.split("."):
                resolved = getattr(resolved, part)
        except AttributeError:
            raise TypeError(
                f"'{module_path}.{qualname}' does not resolve to a real attribute — "
                f"can't be enqueued as a plain background job."
            ) from None
        if resolved is not fn:
            raise TypeError(
                f"'{module_path}.{qualname}' resolves to a DIFFERENT object than the one "
                f"passed in — it may have been reassigned after definition, or wrapped by a "
                f"decorator that doesn't preserve identity. Can't enqueue it by path."
            )
        return module_path, qualname

    def _dispatch_module_allowed(self, module_path: str) -> bool:
        """The generic dispatch task imports-and-calls whatever
        (module, qualname) arrives in a Redis/Valkey message — without a check,
        anyone with write access to that instance gets arbitrary code execution in
        the worker (e.g. `("os", "system", ["..."], {})`). This bounds it
        to code that belongs to this project: a module whose root is an
        installed plugin's own package (flat layout: package name == plugin
        name, §3.7), or one of the synthetic module names relay/lineup's
        own directory loaders register (api/hooks/tasks files). Checked on
        the WORKER side, where it matters — check_resolvable() on the
        enqueue side is a convenience check, not a security boundary."""
        root = module_path.split(".")[0]
        if root.startswith("_arc_relay_") or root.startswith("_arc_lineup_"):
            return True
        caps = self._kernel.capabilities()
        plugin_names = {cap.plugin for cap in caps.values()}
        return root in plugin_names or root in caps

    def _register_dispatch_task(self, broker: ListQueueBroker, queue: str) -> None:
        """The generic task that actually does the dynamic import + call,
        registered unconditionally the moment `_broker_for` creates a
        broker for `queue` — see the long comment on `_broker_for` above
        for why this can't be deferred until an actual enqueue_by_path()
        call (a worker process needs it registered too, and never calls
        enqueue_by_path() itself).

        `job_type` is always "Task" here, never "Scheduler", by
        construction — this task never declares a `schedule` label of its
        own (unlike `task()`'s wrapper above), so `arc lineup scheduler`'s
        `LabelScheduleSource` can never pick it up in the first place; no
        need to inspect a Context to tell the two apart the way `task()`'s
        wrapper does."""

        # `context: Context = TaskiqDepends()` is TaskIQ's own DI mechanism,
        # the same one task()'s wrapper above uses — it's the only way to
        # see this specific invocation's message labels, which is where the
        # call context of the process that queued the job travels.
        async def _dispatch(
            module_path: str,
            qualname: str,
            args: list,
            kwargs: dict,
            context: Context = TaskiqDepends(),
        ) -> None:
            started_at = arc.tz.utcnow()
            task_name = f"{module_path}.{qualname}"
            queued_by = module_path.split(".")[0] if module_path else None
            labels = self._with_actor(context.message.labels, task_name)
            request_id, triggered_by = self._context_from(labels)
            claim = await self._claim_for_run(
                task_id=context.message.task_id,
                task_name=task_name,
                queue=queue,
                job_type="Task",
                queued_by=queued_by,
                started_at=started_at,
                request_id=request_id,
                triggered_by=triggered_by,
            )
            if claim.skip:
                logger.warning(
                    f"skipping {task_name} (task_id={context.message.task_id}): "
                    f"already claimed or finished by another process"
                )
                return

            async def run() -> None:
                if not self._dispatch_module_allowed(module_path):
                    raise PermissionError(
                        f"refusing to dispatch '{module_path}.{qualname}' — its root module is not "
                        f"an installed ARC plugin package (or a relay/lineup-loaded module). "
                        f"lineup only executes code belonging to this project's own plugins."
                    )
                module = importlib.import_module(module_path)
                target: Any = module
                for part in qualname.split("."):
                    target = getattr(target, part)
                target = self.original(target)  # a declared task this worker does not know by the name it was queued under
                with self._bind_context(labels):
                    await self._run_with_deadline(task_name, lambda: target(*args, **kwargs))

            await self._execute(
                claim,
                run,
                task_id=context.message.task_id,
                task_name=task_name,
                queue=queue,
                job_type="Task",
                queued_by=queued_by,
                started_at=started_at,
                request_id=request_id,
                triggered_by=triggered_by,
            )

        self._dispatch_tasks[queue] = broker.task(task_name=f"lineup._dispatch.{queue}")(_dispatch)

    async def enqueue_by_path(
        self, fn: Any, *args: Any, queue: str = DEFAULT_QUEUE, **kwargs: Any
    ) -> None:
        """Enqueue a PLAIN function — no `@arc.lineup.task(...)`/
        `@arc.relay.task(...)` decoration needed at all, callable from
        anywhere. Prefer `arc.relay.enqueue(fn, queue=..., ...)` in plugin
        code (docs/arc.MD §3.15); this exists on lineup directly mainly
        for relay's own delegation.

        Validates `fn` via check_resolvable() before ever touching Redis/Valkey
        — a bad reference fails here, synchronously, not inside a worker
        process minutes or hours later."""
        await self.dispatch_job(self.prepare_job(fn, args, kwargs, queue=queue))

    # ------------------------------------------------------------------ #
    # Lifecycle — async def open()/close(), the same duck-typed contract
    # every other capability with real connections uses (pgdb/redix);
    # Gateway's ASGI lifespan calls both automatically for every capability
    # that has them (gateway/__init__.py's _open_all_capabilities). A CLI
    # process (worker/scheduler/status) isn't behind Gateway's lifespan at
    # all, so it calls these explicitly itself, same as authn's admin CLI
    # already does for pgdb/redix.
    # ------------------------------------------------------------------ #
    async def open(self) -> None:
        await self.open_producer()
        self.start_reaper()

    async def open_producer(self) -> None:
        """open() WITHOUT the durable-job reaper: brokers are started, so
        enqueue()/enqueue_by_path() work, but this process never claims and
        runs another process's stale jobs. For short-lived processes that
        only need to hand work to a worker — `arc pgdb migrate`, whose
        routines and pgdb.premigration/postmigration handlers enqueue jobs
        — where silently executing abandoned jobs mid-migration would be
        wrong. close() undoes either form."""
        self._opened = True
        for name, broker in self._brokers.items():
            if name not in self._started:
                await broker.startup()
                self._started.add(name)

    async def _ensure_started(self, queue: str) -> None:
        """Start a lazily-created broker if the provider is already open —
        see __init__'s lifecycle comment."""
        if self._opened and queue not in self._started:
            await self._brokers[queue].startup()
            self._started.add(queue)

    async def close(self) -> None:
        await self.stop_reaper()
        for name, broker in self._brokers.items():
            if name in self._started:
                await broker.shutdown()
        self._started.clear()
        self._opened = False

    async def health(self) -> dict:
        """The standard report (admin/_health.py describes it) plus the original `queues` key."""
        queues = self.queues()
        scheduled = len(self.scheduled_tasks())
        return {
            "ok": True,
            "queues": queues,
            "checks": [{"label": "Queues", "status": "ok" if queues else "warning", "detail": ", ".join(queues) if queues else "No queue is configured"}],
            "metrics": [{"label": "Queues", "value": len(queues)}, {"label": "Scheduled tasks", "value": scheduled}],
        }

    # ------------------------------------------------------------------ #
    # Durable-queue recovery — the worker-side half of items 15/19's fix
    # (see enqueue()/enqueue_by_path()'s docstrings for the write side).
    # start_reaper()/stop_reaper() are separate from open()/close() (which
    # call them) because `arc lineup worker` deliberately bypasses open()
    # for its own brokers (it sets is_worker_process on each one first,
    # cli.py's worker() command) while still needing the reaper running —
    # calling start_reaper() directly there gets it without double-starting
    # any broker.
    # ------------------------------------------------------------------ #
    def start_reaper(self) -> None:
        if self._reap_task is None:
            self._reap_task = asyncio.create_task(self._reap_loop())

    async def stop_reaper(self) -> None:
        if self._reap_task is not None:
            self._reap_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reap_task
            self._reap_task = None

    async def _reap_loop(self) -> None:
        while True:
            await asyncio.sleep(_REAP_INTERVAL_SECONDS)
            try:
                # First: the other one waits for every job it runs.
                await self._fail_abandoned_runs()
                await self._reap_and_run_stale()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - one bad pass must not kill the loop
                logger.error(f"lineup durable job reaper pass failed: {exc}")

    def _requeue_grace_seconds(self) -> float:
        """The `lineup_requeue_grace_seconds` setting, falling back to the
        default when it is unset or unusable - the reaper must keep working
        whatever someone typed into settings."""
        try:
            value = float(self._kernel.settings.get(REQUEUE_GRACE_KEY))
        except (TypeError, ValueError, KeyError):
            return float(_DEFAULT_REQUEUE_GRACE_SECONDS)
        return value if value >= 0 else float(_DEFAULT_REQUEUE_GRACE_SECONDS)

    async def _fail_abandoned_runs(self) -> int:
        """Marks runs failed whose worker died (killed, crashed, power cut): "Running", with a lease nobody renews
        any more, and no payload to run them from, which is every run the scheduler started. They are not run
        again: the next scheduled run does the work, or someone starts one by hand.

        `finished_at` is the last sign of life; how long it really ran is not known. The claim token stays: a worker that was only cut off from the
        database, not dead, then still records how the job really ended."""
        async with arc.pgdb.acquire() as conn:
            failed = await conn.fetch(
                "UPDATE \"_job_log\" SET status = 'failed', error = $1, "
                "finished_at = GREATEST(started_at, lease_expires_at - $2::interval) "
                "WHERE id IN (SELECT id FROM \"_job_log\" WHERE executor = 'lineup' AND payload IS NULL "
                "AND status = 'Running' AND lease_expires_at < now() FOR UPDATE SKIP LOCKED) RETURNING id, task_name",
                WORKER_DIED,
                timedelta(seconds=_JOB_LEASE_SECONDS),
            )
        for row in failed:
            logger.error(f"job {row['id']} ({row['task_name']}) marked failed: {WORKER_DIED}")
        return len(failed)

    async def _put_back_abandoned(self) -> None:
        """Jobs whose process died while it ran them ("Running", with a lease nobody renews any more) go back into
        their queue, or are given up after too many times. A job that is merely slow has a lease that its worker
        keeps renewing, and is never taken from it. A row with NO lease comes from a worker that predates leases; it
        is taken only after a long time."""
        async with arc.pgdb.acquire() as conn:
            given_up = await conn.fetch(
                f'WITH ended AS (UPDATE "_job_log" SET {_PUT_BACK} WHERE id IN (SELECT id FROM "_job_log" '
                "WHERE executor = 'lineup' AND payload IS NOT NULL AND status = 'Running' AND (lease_expires_at < now() "
                "OR (lease_expires_at IS NULL AND COALESCE(started_at, queued_at, '-infinity') < $2)) "
                "FOR UPDATE SKIP LOCKED) RETURNING id, task_name, status) SELECT * FROM ended WHERE status = 'failed'",
                GIVEN_UP,
                arc.tz.ago(seconds=_LEGACY_RUNNING_GRACE_SECONDS),
            )
        for row in given_up:
            logger.error(f"job {row['id']} ({row['task_name']}) failed: {GIVEN_UP}")

    # ------------------------------------------------------------------ #
    # Which jobs are really lost. A "Queued" row that is old says little: with every worker busy its message simply
    # waits its turn in Redis. Running it elsewhere then would go past the limits its queue is there for, and load
    # the web servers with it.
    # ------------------------------------------------------------------ #
    def _announced_key(self, queue: str) -> str:
        return f"{self._queue_prefix}worker_of:{queue}"

    async def announce(self, queues: list[str]) -> None:
        """Says in Redis that a worker takes jobs from these queues. Repeated every ANNOUNCE_SECONDS."""
        for queue in queues:
            async with Redis(connection_pool=self._broker_for(queue).connection_pool) as redis:
                await redis.set(self._announced_key(queue), self._worker_id, ex=_ANNOUNCED_FOR_SECONDS)

    async def _lost_before(self, queue: str) -> datetime | None:
        """A job of this queue that was queued before this moment and never started has no message in Redis any more.
        None: no worker takes jobs from the queue, or Redis does not answer.

        Messages are taken in the order they were sent, so it is enough to see how old the next ones are."""
        broker = self._broker_for(queue)
        try:
            async with Redis(connection_pool=broker.connection_pool) as redis:
                if not await redis.exists(self._announced_key(queue)):
                    return None
                next_messages = await redis.lrange(broker.queue_name, -_LOOK_AT_MESSAGES, -1)
        except (RedisError, OSError, asyncio.TimeoutError) as exc:
            logger.warning(f"could not ask Redis about queue {queue!r}: {exc}")
            return None
        if not next_messages:
            return arc.tz.utcnow()
        task_ids = []
        for message in next_messages:
            with contextlib.suppress(Exception):  # not a message of ours: it says nothing about ours
                task_ids.append(broker.formatter.loads(message=message).task_id)
        async with arc.pgdb.acquire() as conn:
            oldest = await conn.fetchval(
                'SELECT min(queued_at) FROM "_job_log" WHERE task_id = ANY($1::text[]) AND status = \'Queued\'', task_ids
            )
        # None of them has a row that waits (runs the scheduler sent have none yet): nothing to go by, so none is lost.
        return oldest or datetime.min.replace(tzinfo=timezone.utc)

    async def _send_again(self, queue: str, queued_before: datetime) -> int:
        """Sends the queue's jobs that nobody is going to start to its workers once more. `queued_at` becomes now, as
        they are at the end of the queue again."""
        async with arc.pgdb.acquire() as conn:
            rows = await conn.fetch(
                'UPDATE "_job_log" SET queued_at = now(), lease_expires_at = NULL WHERE id IN ('
                f'SELECT id FROM "_job_log" WHERE {_LEFT_WAITING} AND queue = $2 '
                "ORDER BY queued_at NULLS FIRST LIMIT $3 FOR UPDATE SKIP LOCKED) RETURNING *",
                queued_before,
                queue,
                _RESEND_BATCH,
            )
        for row in rows:
            payload = row["payload"]
            await self._message(
                row["task_id"], row["task_name"], queue, (payload.get("module") or "", payload.get("qualname") or ""),
                payload.get("args") or [], payload.get("kwargs") or {}, self._row_labels(row),
            )()  # fmt: skip
        if rows:
            logger.info(f"sent {len(rows)} job(s) to queue {queue!r} again")
        return len(rows)

    @staticmethod
    def _row_labels(row: Any) -> dict[str, str]:
        """The call context of a job, from its row: it runs as whoever queued it, with their roles. A row from
        before that was saved only has a name to record, and no roles."""
        saved = (row["payload"] or {}).get("context")
        if saved:
            return dict(saved)
        labels = {"arc_ctx_request_id": row["request_id"], "arc_ctx_actor": row["triggered_by"]}
        return {k: v for k, v in labels.items() if v}

    async def _reap_and_run_stale(self, limit: int | None = None) -> int:
        """Finds the lineup-owned jobs (`executor='lineup'`) that nobody is going to run by themselves, and has them
        run. Gives how many it dealt with. Those are jobs

          * whose process died while it ran them (_put_back_abandoned; ListQueueBroker takes a message off the list
            before the job runs, so Redis has nothing left to deliver again), or was stopped (_execute),
          * that asked to run again later, once that pause is over,
          * whose message never reached Redis, or was lost there: queued for longer than
            `lineup_requeue_grace_seconds`, and no message of theirs waits (_lost_before).

        They are sent to their queue again, so that its workers run them, within the limits those have. Only when no
        worker takes jobs from the queue, or Redis is away, does this process run them itself, from the row's own
        `payload` and without Redis - then also those whose message is still waiting there. When a worker does get
        such a message later, it finds the row claimed and leaves it.

        `FOR UPDATE SKIP LOCKED` lets any number of processes do this at the same time. Rows without a payload (a
        Scheduler-fired run) cannot be run from here and are marked failed by _fail_abandoned_runs; relay has the
        equivalent for its own `executor='relay'` rows (relay/background_jobs.py's _reap_stale_jobs).

        What this process runs itself goes through the same _dispatch_module_allowed() check as a message does. One
        fresh `claim_token` serves the WHOLE batch - see relay's _reap_stale_jobs for why that is still a correct
        fence - and the jobs run CONCURRENTLY, each with its own heartbeat."""
        await self._put_back_abandoned()
        queued_before = arc.tz.ago(seconds=self._requeue_grace_seconds())
        async with arc.pgdb.acquire() as conn:
            queues = [
                row["queue"]
                for row in await conn.fetch(f'SELECT DISTINCT queue FROM "_job_log" WHERE {_LEFT_WAITING}', queued_before)
            ]
        sent, without_worker = 0, []
        for queue in queues:
            lost_before = await self._lost_before(queue)
            if lost_before is None:
                without_worker.append(queue)
            else:
                sent += await self._send_again(queue, min(queued_before, lost_before))
        if not without_worker:
            return sent

        if limit is None:
            limit = _reap_batch_size(getattr(getattr(arc, "pgdb", None), "max_size", None))
        started_at = arc.tz.utcnow()
        lease_until = arc.tz.add(seconds=_JOB_LEASE_SECONDS, base=started_at)
        claim_token = uuid.uuid4().hex
        async with arc.pgdb.acquire() as conn:
            claimed = await conn.fetch(
                "UPDATE \"_job_log\" SET status = 'Running', claimed_by = $2, lease_expires_at = $3, started_at = $4, "
                "claim_token = $5, error = NULL "
                f'WHERE id IN (SELECT id FROM "_job_log" WHERE {_LEFT_WAITING} AND queue = ANY($6::text[]) '
                "ORDER BY queued_at NULLS FIRST LIMIT $7 FOR UPDATE SKIP LOCKED) RETURNING *",
                queued_before,
                self._worker_id,
                lease_until,
                started_at,
                claim_token,
                without_worker,
                limit,
            )

        async def _run_and_log(row: Any) -> None:
            try:
                await self._run_claimed_row(row)
            except Exception as exc:  # noqa: BLE001 - already recorded on the row; keep reaping
                logger.error(f"reaped lineup job {row['id']} failed: {exc}")

        # return_exceptions: when the pass is cancelled, it ends only once every job has recorded that
        await asyncio.gather(*(_run_and_log(row) for row in claimed), return_exceptions=True)
        return sent + len(claimed)

    async def _heartbeat_job_lease(self, row_id: Any, claim_token: str) -> None:
        """Renews lease_expires_at for as long as _run_claimed_row is
        actually running the job's own target(...) coroutine — same shape
        and reasoning as relay.background_jobs._heartbeat_job_lease
        (duplicated here in small rather than shared, for the identical
        "relay optionally depends on lineup, never the other way" reason
        _dispatch_module_allowed is already duplicated between the two).
        Stops renewing, without erroring, the moment `claim_token` no
        longer matches — another poller has already reclaimed this row."""
        try:
            while True:
                await asyncio.sleep(_LEASE_RENEW_INTERVAL_SECONDS)
                lease_until = arc.tz.add(seconds=_JOB_LEASE_SECONDS)
                try:
                    async with arc.pgdb.acquire() as conn:
                        renewed = await conn.fetchval(
                            'UPDATE "_job_log" SET lease_expires_at=$1 '
                            "WHERE id=$2 AND claim_token=$3 RETURNING id",
                            lease_until,
                            row_id,
                            claim_token,
                        )
                except Exception as exc:  # noqa: BLE001 - a missed renewal isn't fatal on its own
                    logger.warning(
                        f"lease heartbeat for lineup job {row_id} failed to write ({exc}) — "
                        f"will retry next interval"
                    )
                    continue
                if renewed is None:
                    logger.warning(
                        f"lease heartbeat for lineup job {row_id}: claim token no longer "
                        f"matches — another poller has already reclaimed it; stopping renewal"
                    )
                    return
        except asyncio.CancelledError:
            pass

    def _reapable_target(self, task_name: str, module_path: str, qualname: str) -> Callable[..., Awaitable[Any]]:
        """The plain function a reaped row should call.

        What a task's module attribute holds is the queue-wrapped task (`wrapped` in task()), which needs
        the context only a TaskIQ worker injects, so calling it from here fails. The reaper has already
        claimed the row and logs its outcome itself, so it runs the ORIGINAL function. That is looked up in
        this process's own task registry first (by the row's task name: it does not depend on how the
        module was imported), then, for a task this process did not register, through the module path."""
        if task_name in self._tasks:
            return self.original(self._tasks[task_name])
        module = importlib.import_module(module_path)
        target: Any = module
        for part in qualname.split("."):
            target = getattr(target, part)
        return self.original(target)

    async def _run_claimed_row(self, row: Any) -> None:
        payload = row["payload"] or {}
        module_path, qualname = payload.get("module"), payload.get("qualname")
        args, kwargs = payload.get("args") or [], payload.get("kwargs") or {}
        task_name = row["task_name"]

        async def run() -> None:
            if not self._dispatch_module_allowed(module_path or ""):
                raise PermissionError(
                    f"refusing to run reaped job '{module_path}.{qualname}' — its root module "
                    f"is not an installed ARC plugin package."
                )
            target = self._reapable_target(task_name, module_path, qualname)
            with self._bind_context(self._with_actor(self._row_labels(row), task_name)):
                await self._run_with_deadline(task_name, lambda: target(*args, **kwargs))

        await self._execute(
            _Claim(row_id=row["id"], token=row["claim_token"]),
            run,
            kind="Reaped",
            task_id=row["task_id"],
            task_name=task_name,
            queue=row["queue"],
            job_type=row["job_type"],
            queued_by=row["queued_by"],
            started_at=row["started_at"],
        )


CONCURRENCY_KEY = "lineup_concurrency"


def _reap_batch_size(pool_size: int | None) -> int:
    """How many abandoned jobs one reaper pass takes on. The pass waits for all of them, in a web
    server as much as in a worker, and each may hold a database connection: a batch as big as the
    pool would leave the web server with none for its requests for as long as the jobs run."""
    return max(1, min(10, pool_size // 4)) if pool_size else 10


def register(kernel: Any) -> None:
    kernel.settings.declare(
        CONCURRENCY_KEY,
        type=int,
        default=0,
        doc="How many background jobs one worker runs at the same time, across all the queues it handles. `0` (the "
        "default) means as many as it has database connections less two (kept free for the jobs' own bookkeeping), so a burst "
        "of jobs waits in the queue instead of piling up inside the worker and timing out. Raise it for jobs that mostly wait for something else "
        "(web calls, email), and raise the database connections with it.",
        applies="restart",
    )
    kernel.settings.declare(
        REQUEUE_GRACE_KEY,
        type=int,
        default=_DEFAULT_REQUEUE_GRACE_SECONDS,
        doc="How many seconds a background job waits in the queue before ARC checks whether it got lost. A job that Redis "
        "lost is sent to its queue again; one that only waits its turn is left alone. When no worker takes jobs from "
        "the queue, or Redis is away, the web servers and the other workers run the job themselves after this time. "
        "Too high and a lost job waits that long before it runs.",
    )
    kernel.settings.declare(
        JOB_TIMEOUT_KEY,
        type=int,
        default=_DEFAULT_JOB_TIMEOUT_SECONDS,
        doc="The longest one background job may run, in seconds. A job that goes over is stopped and recorded as "
        "failed, which also gives back the database connection it was holding: without this a job stuck on "
        "something outside ARC keeps its connection until the worker restarts, and a few of them leave the worker "
        "and the web servers without any. If not set, 1800 (30 minutes). 0 means no limit. A single task can set "
        "its own with `@arc.relay.task(timeout=...)`.",
    )
    from .sharing import declare_settings as declare_sharing_settings

    declare_sharing_settings(kernel)  # lineup_share_idle_workers, lineup_strict_queues
    redix = kernel.get("redix")
    provider = LineupProvider(kernel, redis_url=redix.url, key_prefix=redix.key_prefix)
    # pgdb: needed to write into relay's own `_job_log` table (§3.11/
    # §3.15) whenever a task actually runs — not for durable dispatch
    # itself, which only ever needs redix. Declared as a hard requirement
    # (not best-effort/optional) so a project missing it gets a clear
    # boot-time error instead of every task's log write silently failing
    # forever.
    kernel.export(CAPABILITY, provider, requires=["redix", "pgdb"], optional_requires=[])
