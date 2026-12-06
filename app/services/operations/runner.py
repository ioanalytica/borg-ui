"""The operations runner (spec section 7): loop, lanes, dispatch, follow-ups,
cancellation, and crash recovery. One instance per process."""

import asyncio
import math
import time
import uuid
import weakref
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Optional

import structlog
from fastapi import HTTPException
from sqlalchemy import or_
from sqlalchemy.exc import IntegrityError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session

import app.config as app_config
from app.core.borg_errors import ArchiveListingError, LOCK_CONTENTION_DETAIL_KEY
from app.database.database import (
    _submit_independent_worker,
    checkout_can_wait,
    connect_off_loop,
    run_off_loop,
    run_transaction_off_loop,
    session_has_connection,
)
from app.database.models import (
    Operation,
    OperationsRunnerLease,
    Repository,
    SystemSettings,
    utc_now,
)
from app.services import error_reporter
from app.services.operations import executors as executor_registry
from app.services.operations.events import (
    broadcast_prepared_operation_updated,
    broadcast_operation_progress,
    broadcast_operation_updated,
    prepare_operation_updated,
)
from app.services.operations.followups import enqueue_followups
from app.services.operations.lanes import can_start
from app.services.operations.vocab import (
    INDEX_KINDS,
    SUCCESS_STATUSES,
    TERMINAL_STATUSES,
    is_exclusive,
)
from app.utils.process_utils import is_process_alive

logger = structlog.get_logger()

# An intentional skip lets dependants run, but a skip caused by a failed
# dependency must propagate the failure through the remaining chain.
# Executors that need a predecessor's result read it defensively.
_FAILED_DEPENDENCY_STATUSES = ("failed", "cancelled")
_SATISFIED_DEPENDENCY_STATUSES = SUCCESS_STATUSES | {"skipped"}
# What an executor may return. A deferral is not among them: it is the
# runner's own reaction to the admission's 409 and never an executor's
# choice, so an executor cannot requeue itself by accident.
_OUTCOME_STATUSES = (
    "completed",
    "completed_with_warnings",
    "skipped",
    "failed",
)
# An operation refused by the repository admission (another job holds the
# repository) goes back to the queue instead of failing: the backup
# follow-up listing is enqueued the instant the backup completes, while the
# plan is still creating its prune job, so the lane check can run before the
# prune row exists and admission then refuses the listing. Bounded, so a
# repository that never frees up still ends in a visible failure.
MAX_DEFERRALS = 20
# How often an index row left `running` without a live task is put back to
# `queued` before it fails: a terminal commit that keeps failing (a locked
# database, a full disk) would otherwise re-run the listing every tick.
MAX_REQUEUES = 3
# Each deferral waits before the next attempt, doubling from 5 s to 5 min.
# The runner is woken by every completion anywhere in the system, so without
# the delay a busy install would spend the whole deferral budget in seconds
# while a pending prune sits on the repository. 20 attempts give a
# repository about 75 minutes to free up.
DEFERRAL_DELAY_SECONDS = 5.0
DEFERRAL_MAX_DELAY_SECONDS = 300.0
# How long the runner lease outlives its last renewal (#1166): a holder that
# died without releasing it keeps a replacement waiting this long. Renewed
# every tick, and it has to outlast the tick before `stop()` plus the
# `drain()` after it, whose end releases it.
LEASE_SECONDS = 60.0
REPOSITORY_BUSY_KEY = "backend.errors.jobs.repositoryOperationActive"
# The errors a database that is locked, gone or out of connections raises:
# an outcome whose write fails with one of these is written again on a later
# tick, for as long as it takes. Anything else does not go away by waiting.
TRANSIENT_DATABASE_ERRORS = (OperationalError, InterfaceError, PoolTimeoutError)
# These executors release their connection before server-side Borg work.
# Other executors still use their session on the loop, so give them the
# connection they previously held without making the loop wait for checkout.
_OFF_LOOP_SHELL_KINDS = frozenset(
    {
        "backup",
        "restore",
        "check",
        "prune",
        "compact",
        "delete_archive",
        "restore_check",
    }
)


def deferred_until(op: Operation) -> Optional[float]:
    """The not-before time (epoch seconds) of a deferred operation, if any."""
    raw = (op.params or {}).get("deferred_until")
    if raw is None:
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    # inf would park the operation forever, nan would skip the backoff
    return value if math.isfinite(value) else None


def deferral_count(op: Operation) -> int:
    """How often the operation has been deferred; unreadable bookkeeping
    counts as none rather than crashing the runner."""
    try:
        count = int((op.params or {}).get("deferrals", 0))
    except (TypeError, ValueError, OverflowError):
        # inf overflows int(), nan and text are ValueErrors
        return 0
    return max(count, 0)


def requeue_count(op: Operation) -> int:
    """How often recovery has requeued the abandoned row; unreadable
    bookkeeping counts as none, like `deferral_count`."""
    params = op.params if isinstance(op.params, dict) else {}
    try:
        count = int(params.get("requeues", 0))
    except (TypeError, ValueError, OverflowError):
        return 0
    return max(count, 0)


def repository_busy(exc: BaseException) -> bool:
    """True when the repository is taken for now: the admission's 409
    (repositoryOperationActive), or the waiter's 502 for an agent job whose
    Borg run ended on a lock another process holds (marked
    `lock_contention`, see `wait_for_agent_repository_operation_job`), or
    a server listing's ArchiveListingError. All use the same backoff."""
    if isinstance(exc, ArchiveListingError):
        return exc.is_lock_contention
    detail = getattr(exc, "detail", None)
    if not isinstance(detail, dict):
        return False
    status_code = getattr(exc, "status_code", None)
    if status_code == 409:
        return detail.get("key") == REPOSITORY_BUSY_KEY
    return status_code == 502 and detail.get(LOCK_CONTENTION_DETAIL_KEY) is True


@dataclass
class Outcome:
    status: str = "completed"
    result: Optional[dict] = None
    skip_reason: Optional[str] = None
    error_message: Optional[str] = None
    # The work had ended by itself before a cancel the runner accepted could
    # take effect (an agent reported its job done while the request was on
    # its way). The terminal write keeps this verdict instead of `cancelled`.
    settled: bool = False

    def __post_init__(self):
        if self.status not in _OUTCOME_STATUSES:
            raise ValueError(f"Invalid outcome status: {self.status!r}")


@dataclass
class _UnrecordedOutcome:
    """The terminal state a task of this runner reached but could not
    commit: what `run_operation` would have written. `kind`,
    `repository_id` and `run_id` identify the row beyond its id, which
    SQLite hands out again once the last row is deleted; `fallback` marks an
    outcome only a row still `running` takes: a failure the runner made up
    for a task that ended before any outcome, or the `cancelled` of a task
    that was cancelled outright."""

    kind: str
    repository_id: Optional[int]
    run_id: str
    status: str
    result: Optional[dict]
    skip_reason: Optional[str]
    error_message: Optional[str]
    started_at: Optional[datetime]
    completed_at: datetime
    fallback: bool = False
    # The parent verdict is durable; only its follow-up chain remains.
    parent_committed: bool = False
    # one more try after an error that is not the database's
    retried: bool = False


def operation_log_path(operation_id: int) -> Path:
    return Path(app_config.settings.data_dir) / "logs" / f"operation_{operation_id}.log"


class OperationContext:
    """What an executor gets: the row's identity, a session, progress, logs,
    and a cancellation check."""

    def __init__(
        self,
        runner: "OperationRunner",
        db: Session,
        operation: Operation,
        *,
        resumed: bool = False,
    ):
        self._runner = runner
        self.db = db
        self.operation = operation
        # An agent kept this operation's work running through a server
        # restart (`OperationRunner.attach_recovered`): the executor waits
        # on the agent job there is and starts nothing a second time.
        self.resumed = resumed
        self.operation_id = operation.id
        self.repository_id = operation.repository_id
        self.kind = operation.kind
        self.params = dict(operation.params or {})
        self._last_progress_write = 0.0
        self._log_handle = None

    def cancelled(self) -> bool:
        return self.operation_id in self._runner.cancel_requested

    def cancel_arrived_after(self, completed_at: Optional[datetime]) -> bool:
        """Whether cancellation was requested after a service's verdict."""
        requested_at = self._runner._cancel_requested_at.get(self.operation_id)
        if completed_at is None or requested_at is None:
            return False
        if completed_at.tzinfo is not None:
            completed_at = completed_at.astimezone(timezone.utc).replace(tzinfo=None)
        return completed_at <= requested_at

    async def progress(
        self,
        *,
        percent: Optional[float] = None,
        current: Optional[int] = None,
        total: Optional[int] = None,
        message: Optional[str] = None,
    ) -> None:
        now = time.monotonic()
        final = current is not None and total is not None and current >= total
        if not final and now - self._last_progress_write < 1.0:
            return
        self._last_progress_write = now
        op = self.operation
        if percent is not None:
            op.progress_percent = percent
        if current is not None:
            op.progress_current = current
        if total is not None:
            op.progress_total = total
        if message is not None:
            op.progress_message = message
        self.db.commit()
        await broadcast_operation_progress(op, self.db)

    def log(self, line: str) -> None:
        if self._log_handle is None:
            path = operation_log_path(self.operation_id)
            path.parent.mkdir(parents=True, exist_ok=True)
            self._log_handle = path.open("a", encoding="utf-8")
            if self.operation.log_file_path != str(path):
                self.operation.log_file_path = str(path)
                self.db.commit()
        self._log_handle.write(line + "\n")
        self._log_handle.flush()

    def close(self) -> None:
        if self._log_handle is not None:
            self._log_handle.close()
            self._log_handle = None


def _report_failed_operation(op: Operation, failure: Optional[Exception]) -> None:
    # never lets the report touch the run's outcome
    try:
        # Agent maintenance re-raises the refusal as a RuntimeError for flows
        # with no HTTP context; judge the refusal it carries.
        refusal = failure
        if not isinstance(refusal, HTTPException) and isinstance(
            getattr(refusal, "__cause__", None), HTTPException
        ):
            refusal = refusal.__cause__
        # 504: the agent did not answer in time, the host's state rather than
        # a Borg UI fault (dashboard dc12aab4d0120698).
        expected_refusal = isinstance(refusal, HTTPException) and (
            400 <= refusal.status_code < 500 or refusal.status_code == 504
        )
        if failure is not None and not expected_refusal:
            error_reporter.report_exception(failure, kind="job", component=op.kind)
        else:
            error_reporter.report_failure(
                kind="job",
                type_=f"{op.kind}_failed",
                message=op.error_message or "",
                component=op.kind,
                handled=True,
            )
    except Exception:
        pass


async def _broadcast_updated_after_db_turn(op: Operation, db: Session) -> None:
    """Prepare scoped recipients off the loop, then deliver on the loop."""
    if not checkout_can_wait(db.get_bind()):
        await broadcast_operation_updated(op, db)
        return
    operation_id = op.id
    try:
        prepared = await run_transaction_off_loop(
            db,
            lambda: prepare_operation_updated(op, db),
            keep=(op,),
        )
        await broadcast_prepared_operation_updated(prepared, operation_id)
    except Exception as exc:
        # The row is committed already; a recipient lookup must not change
        # the answer returned to a caller that successfully cancelled it.
        logger.warning(
            "Failed to broadcast operation.updated",
            operation_id=operation_id,
            error=str(exc),
        )


async def _broadcast_updated_id_after_db_turn(operation_id: int, db: Session) -> None:
    """Best-effort notification after a committed write whose row may be expired."""
    try:
        if not checkout_can_wait(db.get_bind()):
            op = db.get(Operation, operation_id)
            if op is not None:
                await broadcast_operation_updated(op, db)
            return

        def prepare():
            op = db.get(Operation, operation_id)
            return prepare_operation_updated(op, db) if op is not None else None

        prepared = await run_transaction_off_loop(db, prepare)
        if prepared is not None:
            await broadcast_prepared_operation_updated(prepared, operation_id)
    except Exception as exc:
        logger.warning(
            "Failed to broadcast operation.updated",
            operation_id=operation_id,
            error=str(exc),
        )


class OperationRunner:
    def __init__(
        self,
        *,
        session_factory=None,
        registry=None,
        agent_work=None,
        owed_work=None,
        poll_interval: float = 5.0,
        deferral_delay: float = DEFERRAL_DELAY_SECONDS,
        lease_seconds: float = LEASE_SECONDS,
    ):
        self._session_factory = session_factory
        self._registry = (
            registry if registry is not None else executor_registry.REGISTRY
        )
        # The checks of the default registry's kinds, unless given: another
        # registry's executors are not the ones they describe.
        default_registry = self._registry is executor_registry.REGISTRY
        if agent_work is None:
            agent_work = executor_registry.AGENT_WORK if default_registry else {}
        if owed_work is None:
            owed_work = executor_registry.OWED_WORK if default_registry else {}
        self._agent_work = agent_work
        self._owed_work = owed_work
        self._poll_interval = poll_interval
        self._deferral_delay = deferral_delay
        self._lease_seconds = lease_seconds
        self._lease_holder = uuid.uuid4().hex
        # None until the first attempt, so a runner that starts without the
        # lease says it is waiting
        self._holds_lease: Optional[bool] = None
        # True once `start()`'s loop has returned: no tick can claim after it
        self._loop_exited = True
        # Set by a drain that timed out: its tasks were cancelled, not
        # finished, and what they started may outlive them
        self._drain_timed_out = False
        self._wake: Optional[asyncio.Event] = None
        # The loop `start()` is running on with that loop's wake event, None
        # outside it: `wake()` reaches the runner through them from any thread
        self._bound: Optional[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = None
        self._stopped = False
        self.running_tasks: dict[int, asyncio.Task] = {}
        # A local task's claim lets an authorized cancel use the fast path
        # without confusing a later row that reused the numeric ID.
        self._task_identities: dict[int, tuple[str, Optional[int], Optional[str]]] = {}
        self.cancel_requested: set[int] = set()
        self._cancel_requested_at: dict[int, datetime] = {}
        # A local claim between its commit and task registration can still
        # accept a cooperative cancel. A queued cancel in flight keeps the
        # tick from claiming the row while that request awaits the pool.
        self._pending_dispatch: set[int] = set()
        self._cancel_inflight: dict[int, int] = {}
        # A request arriving after terminal selection cannot cancel this run.
        self._finalizing: set[int] = set()
        # A deferred row's commit and event must precede a later queued-row
        # cancellation and event. Weak values avoid retaining finished rows.
        self._update_locks: weakref.WeakValueDictionary[int, asyncio.Lock] = (
            weakref.WeakValueDictionary()
        )
        # Operations whose task a shutdown ended while an agent was doing
        # their work, their rows left `running` (`drain`).
        self._detached: set[int] = set()
        # The rows recovery kept because an agent does their work, as the
        # claim `run_operation` takes; `attach_recovered` starts their tasks.
        self._recovered_agent_work: list[dict] = []
        # Terminal outcomes and successful follow-up chains still owed by
        # this runner's tasks; the tick writes them after the task exits.
        self.unrecorded_outcomes: dict[int, _UnrecordedOutcome] = {}

    def _session(self, **options) -> Session:
        """Open a session. Resolved lazily so test fixtures that patch
        app.database.database.SessionLocal reach the runner too."""
        if self._session_factory is not None:
            return self._session_factory(**options)
        from app.database.database import SessionLocal

        return SessionLocal(**options)

    def _update_lock(self, operation_id: int) -> asyncio.Lock:
        lock = self._update_locks.get(operation_id)
        if lock is None:
            lock = asyncio.Lock()
            self._update_locks[operation_id] = lock
        return lock

    def _engine_if_checkout_can_wait(self):
        """The engine of the runner's sessions when a checkout from it can
        wait for a connection; None otherwise (or when it cannot be told)."""
        factory = self._session_factory
        if factory is None:
            from app.database.database import SessionLocal

            factory = SessionLocal
        engine = getattr(factory, "kw", {}).get("bind")
        return engine if checkout_can_wait(engine) else None

    # -- registry helpers (respect an injected registry in tests) ------------

    def _get_executor(self, kind: str):
        return self._registry.get(kind)

    def _registered_kinds(self) -> set[str]:
        return set(self._registry)

    def deferral_delay_for(self, deferrals: int) -> float:
        """Seconds to wait before the attempt after the n-th deferral."""
        return min(
            self._deferral_delay * 2 ** max(deferrals - 1, 0),
            DEFERRAL_MAX_DELAY_SECONDS,
        )

    # -- loop ------------------------------------------------------------------

    def _event(self) -> asyncio.Event:
        if self._wake is None:
            self._wake = asyncio.Event()
        return self._wake

    def wake(self) -> None:
        """End the wait for the next poll. Safe from any thread; a runner
        that is not running has nothing to wake."""
        bound = self._bound
        if bound is None:
            return
        loop, event = bound
        try:
            on_runner_loop = asyncio.get_running_loop() is loop
        except RuntimeError:
            on_runner_loop = False
        if on_runner_loop:
            event.set()
            return
        try:
            # `event` stays that loop's own: a wake that lands after the
            # runner left the loop sets an event nothing waits on
            loop.call_soon_threadsafe(event.set)
        except RuntimeError:
            # the loop closed without `start()` returning on it
            pass

    def stop(self) -> None:
        self._stopped = True

    async def drain(self, timeout: float = 30.0) -> None:
        """Request cooperative cancellation for every running task and wait
        for them to finish, so shutdown goes through
        `OperationContext.cancelled()` instead of a raw task cancellation.
        Call `stop()` first so no new tasks start while draining.

        An operation whose work an agent is doing (a live agent job
        carries it) is not asked to cancel: the agent goes on without this
        process, and a cancel would only reach it through the next one,
        which would then stop the work for a restart. Its task is ended
        where it waits on the job, its row stays `running` and its agent
        job as it is, and the next process's recovery waits on the job
        again. Not one with a cancel already accepted: that request lives
        in this process until its watcher has passed it on, so the
        operation is cancelled like the rest.

        A dispatched entry is normally a real `asyncio.Task`, but a test that
        patches `asyncio.create_task` around a request can catch this
        runner's own `tick()` dispatching newly enqueued work on the same
        event loop mid-request, landing a `MagicMock` in `running_tasks`
        instead. `asyncio.gather` raises `TypeError` outright on anything
        that isn't awaitable, which would otherwise crash every shutdown
        from that point on; filter those out instead of gathering them."""
        task_ids = {
            task: operation_id
            for operation_id, task in self.running_tasks.items()
            if asyncio.isfuture(task)
        }
        tasks = list(task_ids)
        if not tasks:
            self._release_lease_if_idle()
            return
        deadline = time.monotonic() + timeout
        operation_ids = tuple(self.running_tasks)
        if self._engine_if_checkout_can_wait():
            # A bounded shutdown must not leave a blocked lookup in the
            # event loop's default executor, which shutdown itself joins.
            lookup = asyncio.wrap_future(
                _submit_independent_worker(self._drain_snapshot, operation_ids)
            )
            found, _ = await asyncio.wait({lookup}, timeout=timeout)
            if not found:
                # The read has its own session and may finish after drain
                # returns. Its worker cannot hold up this shutdown deadline.
                lookup.add_done_callback(
                    lambda finished: (
                        finished.exception() if not finished.cancelled() else None
                    )
                )
                self._drain_timed_out = True
                logger.warning(
                    "Operations runner drain timed out during job lookup",
                    remaining=len(tasks),
                )
                for task in tasks:
                    if not task.done():
                        operation_id = task_ids[task]
                        if operation_id not in self.cancel_requested:
                            self._detached.add(operation_id)
                        task.add_done_callback(
                            lambda finished: (
                                finished.exception()
                                if not finished.cancelled()
                                else None
                            )
                        )
                        task.cancel()
                return
            snapshot = lookup.result()
        else:
            snapshot = self._drain_snapshot(operation_ids)
        eligible, left_to_agents, unknown = (
            snapshot if snapshot is not None else (set(), set(), set(operation_ids))
        )
        for operation_id in unknown:
            task = self.running_tasks.get(operation_id)
            if operation_id in self.cancel_requested:
                continue
            if asyncio.isfuture(task) and not task.done():
                self._detached.add(operation_id)
                task.cancel()
        for operation_id in left_to_agents:
            task = self.running_tasks.get(operation_id)
            if operation_id in self.cancel_requested:
                continue
            if asyncio.isfuture(task) and not task.done():
                self._detached.add(operation_id)
                task.cancel()
        for operation_id, task in list(self.running_tasks.items()):
            if (
                operation_id in eligible
                and operation_id not in self._detached
                and operation_id not in self._finalizing
                and asyncio.isfuture(task)
                and not task.done()
            ):
                # This task is ours. Setting its cooperative flag needs no
                # database read and cannot wait behind its deferral lock.
                self._mark_cancel(operation_id)
        done, pending = await asyncio.wait(
            tasks, timeout=max(0.0, deadline - time.monotonic())
        )
        for task in done:
            if not task.cancelled():
                task.exception()  # the previous gather consumed these too
        if pending:
            logger.warning(
                "Operations runner drain timed out",
                remaining=len(pending),
            )
            # the lease stays and expires rather than hand that over
            self._drain_timed_out = True
            for task in pending:
                operation_id = task_ids[task]
                if operation_id not in self.cancel_requested:
                    self._detached.add(operation_id)
                task.add_done_callback(
                    lambda finished: (
                        finished.exception() if not finished.cancelled() else None
                    )
                )
                task.cancel()
            return
        self._release_lease_if_idle()

    async def start(self, before_recovery: Optional[Callable[[], None]] = None) -> None:
        """`before_recovery` runs once, as this runner's recovery does, when
        it first holds the lease: the startup sweeps outside the runner touch
        rows a process being replaced may still own too."""
        self._stopped = False
        self._loop_exited = False
        self._drain_timed_out = False
        # A fresh `asyncio.Event` every time: the one from a previous call
        # is bound to that call's event loop (asyncio.Event binds to the
        # loop of its first `wait()`/`clear()`), and reusing it here after
        # that loop closed raises "bound to a different event loop" the
        # instant this loop's `wait()` runs. That's uncaught, so it kills
        # this coroutine right there; nothing awaits it until shutdown's
        # `gather(..., return_exceptions=True)`, which swallows it, so the
        # runner silently stops dispatching for the rest of the process.
        # Production runs `start()` once per process and never hits this;
        # a test suite that builds a fresh app (and event loop) per test
        # does, every time.
        self._wake = asyncio.Event()
        self._bound = (asyncio.get_running_loop(), self._wake)
        # Same reasoning as `_wake`: a task from a previous `start()` belongs
        # to that call's (closed) event loop and can never be gathered by
        # this one's `drain()` anyway. Without this, a task that failed to
        # dispatch as a real `asyncio.Task` (e.g. a test patching
        # `asyncio.create_task` at the exact moment this runner's own tick
        # fires) sits in `running_tasks` forever, since nothing ever
        # completes it to trigger the normal `.pop()` cleanup below - and
        # the next process-lifetime's `drain()` crashes trying to `gather()`
        # it (`TypeError: ... a coroutine or an awaitable is required`).
        self.running_tasks = {}
        self._task_identities = {}
        self._detached = set()
        # Same reasoning: those rows belong to a previous lifetime's database
        # session, and `recover_on_startup` owns rows left running across one.
        self.unrecorded_outcomes = {}
        logger.info("Operations runner started", poll_interval=self._poll_interval)
        recovered = False
        attempted = False
        try:
            while not self._stopped:
                # Recovery, the sweep and the claims all assume this is the
                # only runner; the lease makes that so while a replacement
                # process overlaps this one (#1166).
                # The first attempt as before: on the loop, so that a recovery
                # it allows runs before the app serves the requests it would
                # otherwise race. Every later one in a thread: on the loop, a
                # wait for a pooled connection holds every request.
                held = (
                    await run_off_loop(self._renew_lease)
                    if attempted and self._engine_if_checkout_can_wait()
                    else self._renew_lease()
                )
                attempted = True
                if held:
                    if not recovered:
                        self._recover(before_recovery)
                        recovered = True
                        self.attach_recovered()
                    try:
                        await self.tick()
                    except Exception as exc:  # keep the loop alive
                        logger.error("Operations runner tick failed", error=str(exc))
                try:
                    await asyncio.wait_for(
                        self._event().wait(), timeout=self._poll_interval
                    )
                except asyncio.TimeoutError:
                    pass
                self._event().clear()
        finally:
            self._bound = None
            # With tasks still running, `drain()` releases it once they end.
            self._loop_exited = True
            self._release_lease_if_idle()
        logger.info("Operations runner stopped")

    # -- lease -----------------------------------------------------------------

    def acquire_lease(self, db: Session) -> bool:
        """Take or renew the runner lease; False while another live runner
        holds it."""
        now = utc_now()
        values = {
            "holder": self._lease_holder,
            "expires_at": now + timedelta(seconds=self._lease_seconds),
        }
        taken = (
            db.query(OperationsRunnerLease)
            .filter(
                OperationsRunnerLease.id == 1,
                or_(
                    OperationsRunnerLease.holder == self._lease_holder,
                    OperationsRunnerLease.holder.is_(None),
                    OperationsRunnerLease.expires_at < now,
                ),
            )
            .update(values, synchronize_session=False)
        )
        if taken:
            db.commit()
            return True
        if db.get(OperationsRunnerLease, 1) is not None:
            db.rollback()
            return False
        db.add(OperationsRunnerLease(id=1, **values))
        try:
            db.commit()
        except IntegrityError:  # another runner inserted it first
            db.rollback()
            return False
        return True

    def release_lease(self, db: Session) -> None:
        db.query(OperationsRunnerLease).filter(
            OperationsRunnerLease.id == 1,
            OperationsRunnerLease.holder == self._lease_holder,
        ).update({"holder": None, "expires_at": None}, synchronize_session=False)
        db.commit()

    def _renew_lease(self) -> bool:
        db = self._session()
        try:
            held = self.acquire_lease(db)
        except Exception as exc:
            # a locked database: the tick would fail on it too
            db.rollback()
            logger.warning(
                "Could not renew the operations runner lease", error=str(exc)
            )
            return False
        finally:
            db.close()
        if held != self._holds_lease:
            if held:
                logger.info("Operations runner lease acquired")
            else:
                # ponytail: a runner that loses the lease (a loop stalled past
                # it) keeps the tasks it already started running
                logger.warning(
                    "Operations runner is waiting for the lease, another "
                    "process holds it"
                )
        self._holds_lease = held
        return held

    def _release_lease_if_idle(self) -> None:
        """Hand the lease over only when nothing of this runner can still
        claim or run: the loop has ended and its tasks with it."""
        if not self._loop_exited or self.running_tasks or self._drain_timed_out:
            return
        db = self._session()
        try:
            self.release_lease(db)
        except Exception as exc:  # it expires on its own
            db.rollback()
            logger.warning(
                "Could not release the operations runner lease", error=str(exc)
            )
        finally:
            db.close()
        self._holds_lease = None

    def _recover(self, before_recovery: Optional[Callable[[], None]]) -> None:
        if before_recovery is not None:
            try:
                before_recovery()
            except Exception as exc:
                logger.error("Startup sweeps failed", error=str(exc))
        try:
            db = self._session()
            try:
                self.recover_on_startup(db)
            finally:
                db.close()
        except Exception as exc:
            logger.error("Operations recovery failed", error=str(exc))

    # -- scheduling ------------------------------------------------------------

    async def record_unrecorded_outcomes(self, db: Session) -> int:
        """Write an outcome whose terminal commit failed, or finish a
        successful row's follow-up chain after its separate write failed.
        A failed terminal commit would leave a row `running` until the next
        restart: an exclusive kind holds its repository's lane, and every
        `wait_for_backup_operation` on it polls forever. Only rows this
        process ran are here, so a row another process or inline
        maintenance keeps `running` is never touched. Index kinds normally
        use `requeue_abandoned_index_rows`; an accepted cancellation of a
        just-deferred queued index row is recorded here. The write is
        the terminal write's, which the service that ran the work in its
        own session (a server backup, a maintenance service) does not
        pre-empt: the row it closed gets the task's verdict and the rest of
        what the terminal write carries, its result above all, a cancel the
        task observed included. A row already `failed` or `cancelled` keeps
        that: the service's own failure says the same, another process's
        failure (`recover_on_startup`: "interrupted by restart") is its
        diagnosis of the row, and a cancel written after the task ended (the
        backup cancel route on a row left `running`) is the newer word, as
        is the executor's own. A success still owes any follow-up chain that
        did not complete, once: a chain that already hangs off the row (a
        retry after the chain's commit) is not enqueued again, while a
        plan's maintenance hanging off it is not the chain. An entry stays
        for the next tick until its row and follow-ups are both in, without
        costing the others theirs, for as long as the database is the
        problem (`TRANSIENT_DATABASE_ERRORS`). Any other error is the
        write's own: the entry gets one more try, without its result (the
        one field with content of its own) when the row has not taken it
        yet; failing that it is dropped with an error log, and the row
        stays as it is."""
        recorded = 0
        for operation_id, pending in list(self.unrecorded_outcomes.items()):
            if operation_id in self.running_tasks:
                # a new dispatch owns the row; its task writes the verdict
                del self.unrecorded_outcomes[operation_id]
                continue
            statuses = (
                {"running"}
                if pending.fallback
                else {"running", "skipped", *SUCCESS_STATUSES}
            )
            if pending.status == "cancelled" and not pending.fallback:
                # A cancel accepted while a deferral commit waited can leave
                # the just-requeued row to settle on the next tick.
                statuses.add("queued")
            values = {
                "status": pending.status,
                "result": pending.result,
                "skip_reason": pending.skip_reason,
                "error_message": pending.error_message,
                "completed_at": pending.completed_at,
            }
            if pending.started_at is not None:
                values["started_at"] = pending.started_at
            record_committed = False
            try:
                if pending.parent_committed:
                    # The prior worker committed the result before its
                    # follow-up chain failed. A retry must not rewrite it.
                    op = (
                        db.query(Operation)
                        .filter(
                            Operation.id == operation_id,
                            Operation.kind == pending.kind,
                            Operation.repository_id == pending.repository_id,
                            Operation.run_id == pending.run_id,
                            Operation.status == pending.status,
                        )
                        .populate_existing()
                        .first()
                    )
                    written = int(op is not None)
                else:
                    written = (
                        db.query(Operation)
                        .filter(
                            Operation.id == operation_id,
                            Operation.kind == pending.kind,
                            Operation.repository_id == pending.repository_id,
                            Operation.run_id == pending.run_id,
                            Operation.status.in_(tuple(sorted(statuses))),
                        )
                        .update(values, synchronize_session=False)
                    )
                    db.commit()
                    record_committed = True
                    if written and pending.status in SUCCESS_STATUSES:
                        pending.parent_committed = True
                    op = db.get(Operation, operation_id)
                    if op is not None and op.run_id != pending.run_id:
                        op = None  # the id was handed out again; not this row
                if (
                    op is not None
                    and op.status in SUCCESS_STATUSES
                    and db.query(Operation.id)
                    .filter(
                        Operation.depends_on_id == op.id,
                        Operation.trigger == "followup",
                    )
                    .first()
                    is None
                ):
                    enqueue_followups(
                        db, op, depends_on_id=op.id, available=self._registered_kinds()
                    )
            except TRANSIENT_DATABASE_ERRORS as exc:
                db.rollback()
                logger.warning(
                    "Could not record an operation outcome yet",
                    operation_id=operation_id,
                    error=str(exc),
                )
                continue
            except Exception as exc:
                db.rollback()
                if not pending.retried:
                    pending.retried = True
                    if not record_committed and not pending.parent_committed:
                        pending.result = None
                    logger.warning(
                        "Could not record an operation outcome, trying once more",
                        operation_id=operation_id,
                        without_result=pending.result is None,
                        error=str(exc),
                    )
                else:
                    del self.unrecorded_outcomes[operation_id]
                    logger.error(
                        "Could not record an operation outcome; the row keeps "
                        "its status",
                        operation_id=operation_id,
                        status=pending.status,
                        error=str(exc),
                    )
                continue
            del self.unrecorded_outcomes[operation_id]
            self._clear_cancel(operation_id)
            if not written or op is None:
                continue
            recorded += 1
            if op.status == "failed":
                _report_failed_operation(op, None)
            logger.warning(
                "Recorded an operation outcome after its terminal commit failed",
                operation_id=operation_id,
                status=pending.status,
            )
            try:
                await broadcast_operation_updated(op, db)
            except Exception as exc:  # the row is stored; the board refetches
                logger.warning(
                    "Could not broadcast a recorded operation",
                    operation_id=operation_id,
                    error=str(exc),
                )
        return recorded

    async def requeue_abandoned_index_rows(self, db: Session) -> int:
        """Index rows left `running` by a task this runner no longer has (a
        task that died before its terminal commit, or none at all). The row
        holds no lock, but it would count as running index work for its
        repository and against `index_workers` until the next restart; it
        goes back to `queued` the way `recover_on_startup` puts it, and runs
        again, after the deferral path's backoff so a transient condition
        (a locked database) does not spend the budget in seconds. Bounded:
        after `MAX_REQUEUES` the row fails instead, keeping its start time
        and progress, so a condition that kills the task every time ends in
        a visible failure rather than a listing re-run every tick. The
        caller guards the sweep: a failure in it must not cost the dispatch
        pass. Every index kind is covered, `history_index`
        included, as at startup; the other exclusive kinds are not: their
        process may still be alive, which startup checks and the tick does
        not. An entry that is not a future (a test's patched task) is left
        alone: it cannot be told apart from live work."""
        changed: list[Operation] = []
        for op in (
            db.query(Operation)
            .filter(
                Operation.status == "running",
                Operation.kind.in_(tuple(sorted(INDEX_KINDS))),
            )
            .all()
        ):
            task = self.running_tasks.get(op.id)
            if task is not None and (not asyncio.isfuture(task) or not task.done()):
                continue
            if op.id in self.cancel_requested:
                # The executor observed an accepted cancel but could not
                # commit its terminal state. Finish that cancellation rather
                # than starting the work again after the database recovers.
                op.status = "cancelled"
                op.completed_at = utc_now()
            else:
                self._recover_index_row(op)
            self.running_tasks.pop(op.id, None)
            changed.append(op)
        if not changed:
            return 0
        db.commit()
        logger.warning(
            "Swept abandoned index operations",
            requeued=sum(1 for op in changed if op.status == "queued"),
            failed=sum(1 for op in changed if op.status == "failed"),
            cancelled=sum(1 for op in changed if op.status == "cancelled"),
        )
        for op in changed:
            if op.status == "cancelled":
                self._clear_cancel(op.id)
            try:
                await broadcast_operation_updated(op, db)
            except Exception as exc:  # the row is stored; the board refetches
                logger.warning(
                    "Could not broadcast a requeued operation",
                    operation_id=op.id,
                    error=str(exc),
                )
        return len(changed)

    def _recover_index_row(self, op: Operation) -> None:
        """Apply one retry budget and backoff at startup and during the tick."""
        requeues = requeue_count(op) + 1
        if requeues > MAX_REQUEUES:
            # the row keeps its start time and progress: the only
            # evidence of how far the work got
            op.status = "failed"
            op.error_message = (
                f"lost by the runner again after {MAX_REQUEUES} requeues: the "
                "operation kept ending without a result"
            )
            op.completed_at = utc_now()
        else:
            self._reset_index_row(op)
            params = op.params if isinstance(op.params, dict) else {}
            # the deferral path's gate; a row deferred a few times and then
            # swept keeps the larger of the two backoffs
            backoff = self.deferral_delay_for(max(requeues, deferral_count(op)))
            op.params = {
                **params,
                "requeues": requeues,
                "deferred_until": time.time() + backoff,
            }

    @staticmethod
    def _reset_index_row(op: Operation) -> None:
        op.status = "queued"
        op.error_message = None
        op.started_at = None
        op.process_pid = None
        op.process_start_time = None
        op.progress_percent = None
        op.progress_current = None
        op.progress_total = None
        op.progress_message = None

    def operations_at_work(self) -> set[int]:
        """The operations that still have their task here, whatever their
        row says: an executor can work on after its row reads terminal (an
        agent backup's post-backup hooks, which the agent transport ends the
        row before, #1386), and can still change the outcome. Safe to call
        from another thread."""
        return {
            operation_id
            for operation_id, task in list(self.running_tasks.items())
            if not (asyncio.isfuture(task) and task.done())
        }

    def operations_with_open_outcome(self) -> set[int]:
        """The operations whose row may not show their outcome yet: those at
        work, and those whose task ended before its terminal write reached
        the row (`unrecorded_outcomes`). Safe to call from another thread."""
        at_work = self.operations_at_work()
        return at_work | set(self.unrecorded_outcomes)

    def _lanes_held(self, db: Session) -> set[int]:
        """The repositories whose exclusive operation is still at work
        (`operations_at_work`): no other exclusive operation starts under
        it."""
        ids = self.operations_at_work()
        if not ids:
            return set()
        rows = (
            db.query(Operation.repository_id, Operation.kind)
            .filter(Operation.id.in_(ids))
            .all()
        )
        return {
            repository_id
            for repository_id, kind in rows
            if repository_id is not None and is_exclusive(kind)
        }

    async def tick(self) -> int:
        dispatched = 0
        # The tick queries on the loop. Its session keeps one connection,
        # checked out in a thread, for all of it, its claims' commits
        # included.
        engine = self._engine_if_checkout_can_wait()
        connection = await connect_off_loop(engine) if engine is not None else None
        db: Session = (
            self._session() if connection is None else self._session(bind=connection)
        )
        try:
            try:
                await self.record_unrecorded_outcomes(db)
            except Exception as exc:
                # housekeeping like the sweep below
                db.rollback()
                logger.warning("Recording unrecorded outcomes failed", error=str(exc))
            try:
                await self.requeue_abandoned_index_rows(db)
            except Exception as exc:
                # the sweep is housekeeping; the dispatch pass must not
                # depend on it (a locked database, an unreadable row)
                db.rollback()
                logger.warning(
                    "Sweep of abandoned index operations failed", error=str(exc)
                )
            system_settings = db.query(SystemSettings).first()
            queued = (
                db.query(Operation)
                .filter(Operation.status == "queued")
                .order_by(
                    Operation.priority.asc(),
                    Operation.created_at.asc(),
                    Operation.id.asc(),
                )
                .all()
            )
            queued_identities = {
                op.id: (op.kind, op.repository_id, op.run_id) for op in queued
            }
            now = time.time()
            lanes_held = self._lanes_held(db) if queued else set()
            for op in queued:
                if self._stopped:
                    # a stop during this tick's awaits; the drain after it
                    # waits only for what is already running
                    break
                if op.id in self.running_tasks:
                    continue
                if op.id in self._cancel_inflight:
                    continue
                if op.id in self.unrecorded_outcomes:
                    # The prior task still owes this queued row its accepted
                    # cancellation; recording it is retried before dispatch.
                    continue
                not_before = deferred_until(op)
                if not_before is not None and not_before > now:
                    continue
                if op.depends_on_id is not None:
                    dependency = db.get(Operation, op.depends_on_id)
                    if (
                        dependency is None
                        or dependency.status in _FAILED_DEPENDENCY_STATUSES
                        or (
                            dependency.status == "skipped"
                            and dependency.skip_reason == "dependency_failed"
                        )
                    ):
                        await self._skip(db, op, "dependency_failed")
                        continue
                    if dependency.status not in _SATISFIED_DEPENDENCY_STATUSES:
                        continue
                if self._get_executor(op.kind) is None:
                    await self._skip(db, op, "executor_unavailable")
                    continue
                if is_exclusive(op.kind) and op.repository_id in lanes_held:
                    continue
                if not can_start(db, op, system_settings):
                    continue
                if op.id in self._cancel_inflight:
                    # The request may have started during a dependency await
                    # above; do not claim until its queued write has settled.
                    continue
                # Conditional claim: the candidates were loaded before the
                # awaits above, and a cancel can commit during one of them.
                # Only a row still queued is taken; otherwise it is left as
                # whoever changed it wrote it.
                pending_id = op.id
                pending_identity = queued_identities[pending_id]
                claimed_at = utc_now()
                claimed = (
                    db.query(Operation)
                    .filter(
                        Operation.id == pending_id,
                        Operation.kind == pending_identity[0],
                        Operation.repository_id == pending_identity[1],
                        Operation.run_id == pending_identity[2],
                        Operation.status == "queued",
                    )
                    .update(
                        {"status": "running", "started_at": claimed_at},
                        synchronize_session=False,
                    )
                )
                db.commit()
                if not claimed:
                    db.expire(op)
                    continue
                self._task_identities[pending_id] = pending_identity
                self._pending_dispatch.add(pending_id)
                try:
                    db.refresh(op)
                    try:
                        await broadcast_operation_updated(op, db)
                    except Exception as exc:
                        logger.warning(
                            "Could not broadcast a claimed operation",
                            operation_id=op.id,
                            error=str(exc),
                        )
                    self.running_tasks[pending_id] = asyncio.create_task(
                        self.run_operation(
                            pending_id,
                            kind=pending_identity[0],
                            repository_id=pending_identity[1],
                            run_id=pending_identity[2],
                            claimed_at=claimed_at,
                        )
                    )
                finally:
                    self._pending_dispatch.discard(pending_id)
                    if pending_id not in self.running_tasks:
                        self._task_identities.pop(pending_id, None)
                if is_exclusive(op.kind) and op.repository_id is not None:
                    lanes_held.add(op.repository_id)
                dispatched += 1
        finally:
            db.close()
            if connection is not None:
                connection.close()
        return dispatched

    async def _skip(self, db: Session, op: Operation, reason: str) -> None:
        op.status = "skipped"
        op.skip_reason = reason
        op.completed_at = utc_now()
        db.commit()
        await broadcast_operation_updated(op, db)

    # -- execution -------------------------------------------------------------

    async def run_operation(
        self,
        operation_id: int,
        *,
        kind: Optional[str] = None,
        repository_id: Optional[int] = None,
        run_id: Optional[str] = None,
        claimed_at: Optional[datetime] = None,
        resumed: bool = False,
    ) -> None:
        """`kind`, `repository_id`, `run_id` and `claimed_at` are the tick's
        claim: the row is `running` because of this task from here on, even
        when its first read below fails, so the outcome bookkeeping in
        `finally` does not depend on that read.

        `resumed` is a row recovery kept for the agent that does its work.
        The agent's report may end the row before this task first reads it,
        and leaves the rest to the task it found waiting: so this one goes
        on from a row that already reads terminal too."""
        db: Session = self._session()
        ctx: Optional[OperationContext] = None
        deferred = False
        detached = False
        superseded = False
        terminal_committed = False
        followups_pending = False
        terminal: Optional[_UnrecordedOutcome] = None
        finalizing = False
        update_lock: Optional[asyncio.Lock] = None
        update_lock_held = False
        loaded_claim: Optional[_UnrecordedOutcome] = None
        claim_identity = (
            (kind, repository_id, run_id)
            if kind is not None and run_id is not None
            else None
        )
        if kind is not None and run_id is not None:
            self._task_identities[operation_id] = (kind, repository_id, run_id)
        try:

            def load_operation():
                nonlocal loaded_claim
                row = db.get(Operation, operation_id)
                if row is not None:
                    # The transaction's cleanup may expire this instance
                    # before a cancellation reaches the event loop.
                    loaded_claim = self._terminal_of(row)
                return row

            try:
                op = await run_transaction_off_loop(
                    db, load_operation, keep_result=True
                )
            except asyncio.CancelledError:
                if operation_id in self._detached:
                    detached = True
                    raise
                if loaded_claim is not None:
                    if loaded_claim.status != "running" or (
                        claim_identity is not None
                        and (
                            loaded_claim.kind,
                            loaded_claim.repository_id,
                            loaded_claim.run_id,
                        )
                        != claim_identity
                    ):
                        kind = None
                        self._clear_cancel(operation_id)
                        raise
                    kind = loaded_claim.kind
                    repository_id = loaded_claim.repository_id
                    run_id = loaded_claim.run_id
                    claimed_at = loaded_claim.started_at
                    terminal = replace(
                        loaded_claim,
                        status="cancelled",
                        completed_at=utc_now(),
                        fallback=True,
                    )

                def cancel_initial_read():
                    nonlocal terminal, terminal_committed
                    row = db.get(Operation, operation_id)
                    if (
                        row is None
                        or row.status != "running"
                        or (
                            claim_identity is not None
                            and (row.kind, row.repository_id, row.run_id)
                            != claim_identity
                        )
                    ):
                        terminal_committed = True
                        return None
                    completed_at = utc_now()
                    started_at = row.started_at or claimed_at
                    terminal = replace(
                        self._terminal_of(row),
                        status="cancelled",
                        started_at=started_at,
                        completed_at=completed_at,
                        fallback=True,
                    )
                    criteria = [
                        Operation.id == operation_id,
                        Operation.status == "running",
                    ]
                    if claim_identity is not None:
                        criteria.extend(
                            (
                                Operation.kind == claim_identity[0],
                                Operation.repository_id == claim_identity[1],
                                Operation.run_id == claim_identity[2],
                            )
                        )
                    updated = (
                        db.query(Operation)
                        .filter(*criteria)
                        .update(
                            {
                                Operation.status: "cancelled",
                                Operation.started_at: started_at,
                                Operation.completed_at: completed_at,
                            },
                            synchronize_session=False,
                        )
                    )
                    db.commit()
                    terminal_committed = True
                    if updated:
                        db.refresh(row)
                        return row
                    return None

                cancelled_row = await run_transaction_off_loop(
                    db, cancel_initial_read, keep_result=True
                )
                if cancelled_row is not None:
                    await _broadcast_updated_after_db_turn(cancelled_row, db)
                raise
            if (
                op is None
                or not (
                    op.status == "running"
                    or (resumed and op.status in TERMINAL_STATUSES)
                )
                or (
                    claim_identity is not None
                    and (op.kind, op.repository_id, op.run_id) != claim_identity
                )
            ):
                kind = None  # not this task's row
                self._clear_cancel(operation_id)
                return
            kind = op.kind
            repository_id = op.repository_id
            run_id = op.run_id
            self._task_identities[operation_id] = (kind, repository_id, run_id)
            # The start this dispatch's claim wrote. An executor that hands
            # its row to a service which claims it through `claim_running`
            # (`executors/maintenance.py`) clears it first; a service that
            # never gets that far leaves the row with no start, and the
            # terminal writes below put this one back so the run keeps its
            # place in the history and its duration.
            claimed_at = op.started_at
            executor = self._get_executor(op.kind)
            ctx = OperationContext(self, db, op, resumed=resumed)
            outcome: Optional[Outcome]
            busy_error: Optional[str] = None
            failure: Optional[Exception] = None
            held_connection_turn = op.kind not in _OFF_LOOP_SHELL_KINDS and (
                checkout_can_wait(db.get_bind())
            )
            try:
                if held_connection_turn:
                    await run_off_loop(db.connection)
                outcome = await executor(ctx)
            except asyncio.CancelledError:
                if operation_id in self._detached:
                    # Left to its agent by a shutdown (`drain`): the row
                    # stays `running` for the next process's recovery.
                    detached = True
                    raise

                # Only while the row still runs. One that has ended keeps
                # what it says: an agent reported its backup done and this
                # task was at the backup's post-backup hooks, which the
                # next process finishes.
                def commit_cancel():
                    nonlocal terminal, terminal_committed
                    completed_at = utc_now()
                    started_at = op.started_at or claimed_at
                    terminal = replace(
                        self._terminal_of(op),
                        status="cancelled",
                        started_at=started_at,
                        completed_at=completed_at,
                        fallback=True,
                    )
                    cancelled = (
                        db.query(Operation)
                        .filter(
                            Operation.id == operation_id,
                            Operation.status == "running",
                        )
                        .update(
                            {
                                Operation.status: "cancelled",
                                Operation.started_at: started_at,
                                Operation.completed_at: completed_at,
                            },
                            synchronize_session=False,
                        )
                    )
                    db.commit()
                    terminal_committed = True
                    if cancelled:
                        db.refresh(op)
                    return cancelled

                cancelled = await run_transaction_off_loop(
                    db,
                    commit_cancel,
                    keep=(op,),
                    independent_worker=session_has_connection(db),
                )
                if cancelled:
                    await _broadcast_updated_after_db_turn(op, db)
                raise
            except Exception as exc:
                # A resumed run is never put back on the queue: its work
                # was started before the restart, by a caller whose
                # arguments are not all on the row (an inline dry run),
                # and a second dispatch would start it from the row alone.
                if repository_busy(exc) and not resumed:
                    busy_error = "\n".join((str(exc), *getattr(exc, "__notes__", ())))
                    # a cancel that arrived while the operation was being
                    # refused wins: requeueing would drop the request in
                    # `finally`, so the refusal falls through to the
                    # cancelled path below with the admission's message
                    outcome = Outcome(error_message=busy_error)
                else:
                    failure = exc
                    logger.exception(
                        "Operation failed", operation_id=operation_id, kind=kind
                    )
                    outcome = Outcome(
                        status="failed",
                        error_message=str(exc) or exc.__class__.__name__,
                    )
            if outcome is None:
                outcome = Outcome()
            if busy_error is not None and operation_id not in self.cancel_requested:
                update_lock = self._update_lock(operation_id)
                await update_lock.acquire()
                update_lock_held = True
                deferred_cancel_base: Optional[_UnrecordedOutcome] = None

                def cancel_deferred():
                    nonlocal deferred, terminal, terminal_committed
                    if deferred_cancel_base is None:
                        raise RuntimeError(
                            "deferred operation has no cancellation snapshot"
                        )
                    completed_at = utc_now()
                    terminal = replace(
                        deferred_cancel_base,
                        status="cancelled",
                        completed_at=completed_at,
                        fallback=False,
                    )
                    deferred = False
                    db.query(Operation).filter(
                        Operation.id == operation_id,
                        Operation.status == "queued",
                    ).update(
                        {
                            Operation.status: "cancelled",
                            Operation.completed_at: completed_at,
                        },
                        synchronize_session=False,
                    )
                    db.commit()
                    terminal_committed = True
                    db.refresh(op)

                def defer_if_possible():
                    nonlocal deferred, deferred_cancel_base
                    deferrals = deferral_count(op) + 1
                    if deferrals > MAX_DEFERRALS:
                        return deferrals
                    delay = self.deferral_delay_for(deferrals)
                    op.status = "queued"
                    op.started_at = None
                    op.error_message = None
                    op.params = {
                        **(op.params or {}),
                        "deferrals": deferrals,
                        "deferred_until": time.time() + delay,
                    }
                    # Capture the queued row while it is loaded. The commit
                    # expires it, and refreshing it before an accepted cancel
                    # is saved can fail after the requeue already succeeded.
                    deferred_cancel_base = self._terminal_of(op)
                    db.commit()
                    # A task cancelled while the worker commits has already
                    # returned this row to the queue. Do not record a
                    # fallback failure for it in the outer finally block.
                    deferred = True
                    # The task may itself be cancelled by shutdown while
                    # this worker is committing. Settle an accepted user
                    # cancellation here before that task can unwind.
                    if operation_id in self.cancel_requested:
                        cancel_deferred()
                    return deferrals

                try:
                    deferrals = await run_transaction_off_loop(
                        db,
                        defer_if_possible,
                        keep=(op,),
                        independent_worker=session_has_connection(db),
                    )
                except Exception as exc:
                    if terminal is not None and terminal.status == "cancelled":
                        # The requeue committed, but persisting an accepted
                        # cancel failed. Keep its snapshot for the tick;
                        # turning this into a requeue failure would lose it.
                        raise
                    if deferred:
                        # The requeue committed; only the subsequent refresh
                        # failed. Leave the queued row for its next dispatch.
                        logger.warning(
                            "Could not refresh a deferred operation",
                            operation_id=operation_id,
                            error=str(exc),
                        )
                        if operation_id not in self.cancel_requested:
                            await _broadcast_updated_id_after_db_turn(operation_id, db)
                        return
                    # The row would otherwise stay `running` with no task
                    # behind it until the next restart: fail it instead.
                    logger.exception(
                        "Operation requeue failed",
                        operation_id=operation_id,
                        kind=kind,
                    )
                    outcome = Outcome(
                        status="failed",
                        error_message=(
                            f"could not requeue the deferred operation: {exc}"
                        ),
                    )
                else:
                    if deferrals > MAX_DEFERRALS:
                        outcome = Outcome(
                            status="failed",
                            error_message=(
                                f"repository still busy after {MAX_DEFERRALS} attempts: "
                                f"{busy_error}"
                            ),
                        )
                    else:
                        if terminal_committed or operation_id in self.cancel_requested:
                            if not terminal_committed:
                                await run_transaction_off_loop(
                                    db,
                                    cancel_deferred,
                                    keep=(op,),
                                    independent_worker=session_has_connection(db),
                                )
                            await _broadcast_updated_after_db_turn(op, db)
                            return
                        logger.info(
                            "Operation deferred, repository busy",
                            operation_id=operation_id,
                            kind=kind,
                            deferrals=deferrals,
                        )
                        # No wake, and the tick skips the operation until
                        # deferred_until: other completions do not burn it.
                        await _broadcast_updated_after_db_turn(op, db)
                        return

            def commit_terminal():
                nonlocal terminal, terminal_committed, followups_pending, superseded
                if op.status == "cancelled" or (
                    operation_id in self.cancel_requested
                    and (outcome.status != "failed" or busy_error is not None)
                    and not outcome.settled
                ):
                    op.status = "cancelled"
                else:
                    op.status = outcome.status
                op.result = outcome.result
                op.skip_reason = outcome.skip_reason
                op.error_message = outcome.error_message
                if op.started_at is None:
                    op.started_at = claimed_at
                op.completed_at = utc_now()
                terminal = self._terminal_of(op)
                # The identity guard belongs on the write itself: SQLite does
                # not lock a row read, and a deleted id can be reused before
                # an ORM flush. The snapshot above survives a failed write.
                updated = (
                    db.query(Operation)
                    .filter(
                        Operation.id == operation_id,
                        Operation.kind == kind,
                        Operation.repository_id == repository_id,
                        Operation.run_id == run_id,
                    )
                    .update(
                        {
                            "status": terminal.status,
                            "result": terminal.result,
                            "skip_reason": terminal.skip_reason,
                            "error_message": terminal.error_message,
                            "started_at": terminal.started_at,
                            "completed_at": terminal.completed_at,
                        },
                        synchronize_session=False,
                    )
                )
                if not updated:
                    # The old operation was deleted while this worker waited.
                    superseded = True
                    db.rollback()
                    return
                # Discard the pending ORM changes so commit cannot write them
                # over the guarded UPDATE. The row is reloaded if follow-ups
                # need it after the commit.
                db.expire(op)
                db.commit()
                terminal_committed = True
                # The worker must finish the successful row's chain even if
                # the task is cancelled while waiting for this commit. Use
                # the snapshot: reading an expired row here can itself fail.
                followups_pending = terminal.status in SUCCESS_STATUSES
                if followups_pending:
                    enqueue_followups(
                        db,
                        op,
                        depends_on_id=op.id,
                        available=self._registered_kinds(),
                    )
                    followups_pending = False

            finalizing = True
            self._finalizing.add(operation_id)
            await run_transaction_off_loop(
                db,
                commit_terminal,
                keep=(op,),
                independent_worker=session_has_connection(db),
            )
            if superseded:
                return
            if op.status == "failed":
                _report_failed_operation(op, failure)
            await _broadcast_updated_after_db_turn(op, db)
        finally:
            if deferred and operation_id in self.cancel_requested:
                # The worker may have checked the flag before request_cancel
                # accepted it, while this task was still awaiting that worker.
                # Settle the queued row before a task cancellation can end it.
                try:
                    await run_transaction_off_loop(
                        db,
                        cancel_deferred,
                        keep=(op,),
                        independent_worker=session_has_connection(db),
                    )
                except asyncio.CancelledError:
                    # The worker still finished; preserve the cancellation
                    # already unwinding this task and continue cleanup.
                    pass
                except Exception as exc:
                    logger.warning(
                        "Could not settle deferred cancellation",
                        operation_id=operation_id,
                        error=str(exc),
                    )
                if terminal_committed:
                    try:
                        await _broadcast_updated_after_db_turn(op, db)
                    except (Exception, asyncio.CancelledError) as exc:
                        logger.warning(
                            "Could not broadcast deferred cancellation",
                            operation_id=operation_id,
                            error=str(exc),
                        )

            def finish_run():
                try:
                    if (
                        kind is not None
                        and run_id is not None
                        and (
                            kind not in INDEX_KINDS
                            or (terminal is not None and terminal.status == "cancelled")
                            or followups_pending
                        )
                        and (not terminal_committed or followups_pending)
                        and not deferred
                        and not detached
                        and not superseded
                    ):
                        # The row stays `running` without a task, or `queued`
                        # after a failed deferred cancellation. The tick
                        # writes this task's accepted outcome on its next turn.
                        cancelled = operation_id in self.cancel_requested
                        pending = terminal or _UnrecordedOutcome(
                            kind=kind,
                            repository_id=repository_id,
                            run_id=run_id,
                            status="cancelled" if cancelled else "failed",
                            result=None,
                            skip_reason=None,
                            error_message=(
                                None
                                if cancelled
                                else "the operation ended without a recorded result"
                            ),
                            started_at=claimed_at,
                            completed_at=utc_now(),
                            fallback=True,
                        )
                        if terminal_committed and followups_pending:
                            pending.parent_committed = True
                        self.unrecorded_outcomes[operation_id] = pending
                finally:
                    # The lock must open even if closing a log or database
                    # session fails, so a later cancel can settle the row.
                    self.running_tasks.pop(operation_id, None)
                    self._task_identities.pop(operation_id, None)
                    if terminal_committed or superseded:
                        self._clear_cancel(operation_id)
                    self._detached.discard(operation_id)
                    if finalizing:
                        self._finalizing.discard(operation_id)
                    if update_lock_held and update_lock is not None:
                        update_lock.release()
                    if not deferred:
                        self.wake()

            try:
                if ctx is not None:
                    ctx.close()
            finally:
                try:
                    db.close()
                finally:
                    finish_run()

    @staticmethod
    def _terminal_of(op: Operation) -> _UnrecordedOutcome:
        """Snapshot the terminal fields before their commit: a failed commit
        expires them."""
        return _UnrecordedOutcome(
            kind=op.kind,
            repository_id=op.repository_id,
            run_id=op.run_id,
            status=op.status,
            result=op.result,
            skip_reason=op.skip_reason,
            error_message=op.error_message,
            started_at=op.started_at,
            completed_at=op.completed_at,
        )

    # -- cancellation ----------------------------------------------------------

    def _mark_cancel(self, operation_id: int) -> None:
        if operation_id not in self.cancel_requested:
            self._cancel_requested_at[operation_id] = utc_now()
        self.cancel_requested.add(operation_id)

    def _clear_cancel(self, operation_id: int) -> None:
        self.cancel_requested.discard(operation_id)
        self._cancel_requested_at.pop(operation_id, None)

    def is_finalizing(self, operation_id: int) -> bool:
        """Whether this process has selected a terminal verdict for the run."""
        return operation_id in self._finalizing

    async def request_cancel(
        self,
        operation_id: int,
        *,
        expected_identity: Optional[tuple[str, Optional[int], Optional[str]]] = None,
    ) -> bool:
        def accept_local_cancel() -> bool:
            if operation_id in self._finalizing or operation_id in self._detached:
                return False
            if (
                expected_identity is not None
                and self._task_identities.get(operation_id) != expected_identity
            ):
                return False
            task = self.running_tasks.get(operation_id)
            if operation_id in self._pending_dispatch or (
                task is not None and (not asyncio.isfuture(task) or not task.done())
            ):
                self._mark_cancel(operation_id)
                return True
            return False

        # A local task may hold the pool's last connection until it reaches
        # deferral. It needs no database read to accept its cooperative flag.
        if operation_id in self._finalizing:
            return False
        if accept_local_cancel():
            return True
        self._cancel_inflight[operation_id] = (
            self._cancel_inflight.get(operation_id, 0) + 1
        )
        try:
            return await self._request_cancel_from_db(
                operation_id, accept_local_cancel, expected_identity
            )
        finally:
            remaining = self._cancel_inflight[operation_id] - 1
            if remaining:
                self._cancel_inflight[operation_id] = remaining
            else:
                self._cancel_inflight.pop(operation_id, None)

    async def _request_cancel_from_db(
        self, operation_id, accept_local_cancel, expected_identity
    ) -> bool:
        if operation_id in self._finalizing:
            return False
        async with self._update_lock(operation_id):
            if accept_local_cancel():
                return True
            # The verdict has already been selected. A caller may still hold
            # its own connection, so waiting for the terminal writer can
            # starve it.
            if operation_id in self._finalizing:
                return False
            db: Session = self._session()
            try:
                op = await run_transaction_off_loop(
                    db,
                    lambda: db.get(Operation, operation_id),
                    keep_result=True,
                )
                if op is None:
                    return False
                if (
                    expected_identity is not None
                    and (
                        op.kind,
                        op.repository_id,
                        op.run_id,
                    )
                    != expected_identity
                ):
                    return False
                if op.status == "queued":
                    # The read transaction ended before this write. SQLite
                    # can reuse a deleted row's ID in the meantime.
                    expected_kind = op.kind
                    expected_repository_id = op.repository_id
                    expected_run_id = op.run_id

                    def commit_queued_cancel():
                        completed_at = utc_now()
                        updated = (
                            db.query(Operation)
                            .filter(
                                Operation.id == operation_id,
                                Operation.kind == expected_kind,
                                Operation.repository_id == expected_repository_id,
                                Operation.run_id == expected_run_id,
                                Operation.status == "queued",
                            )
                            .update(
                                {
                                    Operation.status: "cancelled",
                                    Operation.completed_at: completed_at,
                                },
                                synchronize_session=False,
                            )
                        )
                        db.commit()
                        return bool(updated)

                    changed = await run_transaction_off_loop(db, commit_queued_cancel)
                    if changed:
                        await _broadcast_updated_id_after_db_turn(operation_id, db)
                        return True
                    # The tick may have claimed this queued row while the
                    # conditional update waited. It registers a local task
                    # after broadcasting the claim, so cover both stages.
                    if expected_identity is not None:
                        current = await run_transaction_off_loop(
                            db,
                            lambda: db.get(Operation, operation_id),
                            keep_result=True,
                        )
                        if (
                            current is None
                            or (
                                current.kind,
                                current.repository_id,
                                current.run_id,
                            )
                            != expected_identity
                        ):
                            return False
                    return accept_local_cancel()
                if op.status == "running":
                    # Cooperative cancellation reaches only a live task in
                    # this process, before it selects a terminal verdict.
                    return accept_local_cancel()
                return False
            finally:
                db.close()

    # -- recovery --------------------------------------------------------------

    def _recover_repository_lock(self, db: Session, op: Operation) -> None:
        from app.services.repository_executor import is_agent_executor
        from app.utils.process_utils import (
            _is_remote_repository,
            break_repository_lock,
        )

        if op.repository_id is None:
            return
        repository = db.get(Repository, op.repository_id)
        if repository is None:
            return
        try:
            if is_agent_executor(repository):
                logger.warning(
                    "Interrupted managed-agent operation may still hold its lock",
                    operation_id=op.id,
                    repository_id=repository.id,
                )
                return
            if _is_remote_repository(repository, db):
                logger.warning(
                    "Interrupted remote operation may still hold its lock",
                    operation_id=op.id,
                    repository_id=repository.id,
                )
                return
            if break_repository_lock(repository):
                logger.info(
                    "Broke lock for local repository after restart",
                    operation_id=op.id,
                    repository_id=repository.id,
                )
            else:
                logger.warning(
                    "Failed to break lock for local repository after restart",
                    operation_id=op.id,
                    repository_id=repository.id,
                )
        except Exception as exc:
            logger.warning(
                "Lock recovery raised",
                operation_id=op.id,
                error=str(exc),
            )

    def recover_on_startup(self, db: Session) -> dict:
        counts = {"requeued": 0, "failed": 0, "kept": 0}
        self._recovered_agent_work = []
        for op in db.query(Operation).filter(Operation.status == "running").all():
            if op.kind in INDEX_KINDS:
                self._recover_index_row(op)
                counts["requeued" if op.status == "queued" else "failed"] += 1
            elif op.process_pid and is_process_alive(
                op.process_pid, int(op.process_start_time or 0)
            ):
                counts["kept"] += 1
            elif self._agent_does_the_work(db, op):
                # The agent went on through the restart, and its report
                # ends the row as it would have: kept, and waited on again
                # (`attach_recovered`).
                counts["kept"] += 1
                self._recovered_agent_work.append(
                    {
                        "operation_id": op.id,
                        "kind": op.kind,
                        "repository_id": op.repository_id,
                        "run_id": op.run_id,
                        "claimed_at": op.started_at,
                    }
                )
            else:
                # Only while the row still runs: an agent's report can end
                # it between this pass's read and here, and what it
                # recorded stays.
                failed = (
                    db.query(Operation)
                    .filter(Operation.id == op.id, Operation.status == "running")
                    .update(
                        {
                            Operation.status: "failed",
                            # after the lines a startup sweep wrote first,
                            # such as a backup's post-backup hooks still to
                            # run (#1429)
                            Operation.error_message: "\n".join(
                                filter(
                                    None, ["interrupted by restart", op.error_message]
                                )
                            ),
                            Operation.completed_at: utc_now(),
                        },
                        synchronize_session=False,
                    )
                )
                db.expire(op, ["status", "error_message", "completed_at"])
                if not failed:
                    continue
                counts["failed"] += 1
                # Spec 7.6: a local repository gets the lock-break attempt the
                # per-table sweep used to make; a remote one does not, because
                # the remote process may still be running.
                if is_exclusive(op.kind):
                    self._recover_repository_lock(db, op)
        db.commit()
        logger.info("Operations recovery completed", **counts)
        self._recover_owed_work(db)
        return counts

    def _recover_owed_work(self, db: Session) -> None:
        """Rows the agent's report ended while no task waited on it: it
        reached a process that had not recovered yet (one that serves while
        another still holds the lease, or waits out a dead holder's). The
        report then closes the row by itself, and what the executor does
        after the agent's verdict is still owed. A resumed task does it."""
        listed = {claim["operation_id"] for claim in self._recovered_agent_work}
        for kind, find in self._owed_work.items():
            try:
                owed = find(db)
            except Exception as exc:
                db.rollback()
                logger.warning(
                    "Could not look for work still owed after a restart",
                    kind=kind,
                    error=str(exc),
                )
                continue
            for op in owed:
                if op.id in listed:
                    continue
                listed.add(op.id)
                self._recovered_agent_work.append(
                    {
                        "operation_id": op.id,
                        "kind": op.kind,
                        "repository_id": op.repository_id,
                        "run_id": op.run_id,
                        "claimed_at": op.started_at,
                    }
                )
        # the lookups' read is over before the tasks start
        db.rollback()

    def _agent_does_the_work(self, db: Session, op: Operation) -> bool:
        check = self._agent_work.get(op.kind)
        return check is not None and check(db, op)

    def _drain_snapshot(
        self, operation_ids: tuple[int, ...]
    ) -> Optional[tuple[set[int], set[int], set[int]]]:
        """Read cancellable rows and live agent work in one short DB turn."""
        db = self._session()
        try:
            rows = db.query(Operation).filter(Operation.id.in_(operation_ids)).all()
            eligible = {op.id for op in rows if op.status in ("running", "queued")}
            left_to_agents = set()
            unknown = set()
            for op in rows:
                if op.status != "running":
                    continue
                try:
                    if self._agent_does_the_work(db, op):
                        left_to_agents.add(op.id)
                except Exception as exc:
                    db.rollback()
                    unknown.add(op.id)
                    logger.warning(
                        "Could not classify operation for runner drain",
                        operation_id=op.id,
                        error=str(exc),
                    )
            eligible.difference_update(unknown)
            return eligible, left_to_agents, unknown
        except Exception as exc:
            db.rollback()
            logger.warning("Could not read operations for runner drain", error=str(exc))
            return None
        finally:
            db.close()

    def attach_recovered(self) -> int:
        """Start a task again for each row recovery kept because an agent
        does its work. The executor finds the live agent job and waits on
        it instead of starting the work a second time, and what the agent
        reports goes through the terminal write like any other outcome. A
        row the agent's report ended meanwhile is left as that wrote it."""
        attached = 0
        while self._recovered_agent_work:
            claim = self._recovered_agent_work.pop(0)
            operation_id = claim.pop("operation_id")
            if operation_id in self.running_tasks:
                continue
            self._task_identities[operation_id] = (
                claim["kind"],
                claim["repository_id"],
                claim["run_id"],
            )
            self.running_tasks[operation_id] = asyncio.create_task(
                self.run_operation(operation_id, resumed=True, **claim)
            )
            attached += 1
        if attached:
            logger.info("Waiting again on operations their agents run", count=attached)
        return attached


operation_runner = OperationRunner()
