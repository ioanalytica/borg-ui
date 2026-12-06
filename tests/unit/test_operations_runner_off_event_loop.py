"""The operation runner must give its database connection back while work runs."""

import asyncio
import threading
from datetime import timedelta
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import event
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import set_committed_value

import app.api.operations as operations_api
import app.api.archives as archives_api
import app.api.backup as backup_api
import app.api.restore as restore_api
import app.database.database as database_module
import app.services.operations.runner as runner_module
from app.core.borg_router import BorgRouter
from app.database.database import (
    _OFF_LOOP_WORKERS,
    run_off_loop,
    session_has_connection,
)
from app.database.models import AgentMachine, Operation, Repository, User, utc_now
from app.services.operations.enqueue import enqueue
from app.services.operations import events as operation_events
from app.services.operations.executors import backup as backup_executor
from app.services.operations.executors import maintenance as maintenance_executor
from app.services.operations.executors import restore as restore_executor
from app.services.operations.executors.maintenance import (
    run_check,
    run_compact,
    run_delete_archive,
    run_prune,
)
from app.services.restore_hooks import RestoreHookResult
from app.services.operations.runner import OperationContext, OperationRunner, Outcome
from tests.utils.off_loop import KINDS, POOL_SIZE, Held, a_while, databases, until
from tests.utils.operations import seed_job_operation


@pytest.mark.unit
async def test_cancel_route_releases_its_connection_before_waiting_for_runner(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    with Session(database.side) as seed:
        seed.get(Operation, operation_id).status = "queued"
        seed.commit()
    with database.sessions() as caller:

        class Runner:
            async def request_cancel(self, requested_id, **kwargs):
                assert requested_id == operation_id
                assert not session_has_connection(caller)
                assert kwargs["expected_identity"][1] is not None
                with database.engine.connect() as connection:
                    connection.exec_driver_sql("SELECT 1")
                return True

        monkeypatch.setattr(operations_api, "operation_runner", Runner())
        result = await operations_api.cancel_operation(
            operation_id,
            current_user=SimpleNamespace(role="admin"),
            db=caller,
        )
        assert result == {"status": "cancel_requested"}


@pytest.mark.unit
async def test_cancel_route_does_not_cancel_replacement_after_authorization(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    with Session(database.side) as seed:
        seed.get(Operation, operation_id).status = "queued"
        seed.commit()

    async def executor(ctx):
        return Outcome()

    runner = _runner(database, monkeypatch, tmp_path, executor)
    with database.sessions() as caller:

        class ReplacingRunner:
            async def request_cancel(self, requested_id, **kwargs):
                assert not session_has_connection(caller)
                with Session(database.side) as seed:
                    seed.delete(seed.get(Operation, requested_id))
                    seed.commit()
                    repository = Repository(
                        name="new-access-scope",
                        path=str(tmp_path / "new-access-scope"),
                        encryption="none",
                        compression="lz4",
                    )
                    seed.add(repository)
                    seed.flush()
                    replacement = enqueue(
                        seed, "check", repository_id=repository.id, commit=False
                    )
                    replacement.id = requested_id
                    seed.commit()
                return await runner.request_cancel(requested_id, **kwargs)

        monkeypatch.setattr(operations_api, "operation_runner", ReplacingRunner())
        with pytest.raises(HTTPException) as error:
            await operations_api.cancel_operation(
                operation_id,
                current_user=SimpleNamespace(role="admin"),
                db=caller,
            )
        assert error.value.status_code == 409
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "queued"


@pytest.mark.unit
async def test_identity_checked_local_cancel_needs_no_new_connection(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    with Session(database.side) as check:
        op = check.get(Operation, operation_id)
        expected_identity = (op.kind, op.repository_id, op.run_id)
    started = asyncio.Event()
    release = asyncio.Event()

    async def executor(ctx):
        started.set()
        await release.wait()
        return Outcome()

    runner = _runner(database, monkeypatch, tmp_path, executor)
    task = asyncio.create_task(runner.run_operation(operation_id))
    runner.running_tasks[operation_id] = task
    await _reached(started, task)
    held = None
    try:
        held = await database.hold_every_connection()
        cancel = asyncio.create_task(
            runner.request_cancel(operation_id, expected_identity=expected_identity)
        )
        await a_while()
        assert cancel.done(), "local cancellation waited for a pooled connection"
        assert cancel.result()
    finally:
        release.set()
        if held is not None:
            held.release()
        await asyncio.gather(task, return_exceptions=True)
    await task
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_detached_agent_task_does_not_accept_local_cancel(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    runner = _runner(database, monkeypatch, tmp_path, lambda ctx: None)
    task = asyncio.create_task(asyncio.sleep(60))
    runner.running_tasks[operation_id] = task
    runner._detached.add(operation_id)
    try:
        assert not await runner.request_cancel(operation_id)
        assert operation_id not in runner.cancel_requested
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.unit
async def test_context_compares_cancel_time_with_service_completion(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    runner = _runner(database, monkeypatch, tmp_path, lambda ctx: None)
    with database.sessions() as db:
        ctx = OperationContext(runner, db, db.get(Operation, operation_id))
        runner._mark_cancel(operation_id)
        requested_at = runner._cancel_requested_at[operation_id]
        assert ctx.cancel_arrived_after(requested_at - timedelta(seconds=1))
        assert not ctx.cancel_arrived_after(requested_at + timedelta(seconds=1))
        runner._clear_cancel(operation_id)


@pytest.mark.unit
async def test_drain_keeps_restore_already_completed_by_service(
    database, monkeypatch, tmp_path
):
    operation_id = _running_job(database, tmp_path, "restore")
    service_finished = asyncio.Event()
    release = asyncio.Event()

    async def executor(ctx):
        with Session(database.side) as finisher:
            finisher.get(Operation, operation_id).status = "completed"
            finisher.commit()
        service_finished.set()
        await release.wait()
        return Outcome(status="completed")

    runner = _runner(database, monkeypatch, tmp_path, executor, kind="restore")
    snapshot_read = threading.Event()
    read_snapshot = runner._drain_snapshot

    def observe_snapshot(operation_ids):
        result = read_snapshot(operation_ids)
        snapshot_read.set()
        return result

    monkeypatch.setattr(runner, "_drain_snapshot", observe_snapshot)
    task = asyncio.create_task(runner.run_operation(operation_id))
    runner.running_tasks[operation_id] = task
    await _reached(service_finished, task)
    draining = asyncio.create_task(runner.drain(timeout=2))
    try:
        await until(snapshot_read.is_set, "drain reads the completed restore")
        await a_while()
        assert operation_id not in runner.cancel_requested
    finally:
        release.set()
        await asyncio.gather(task, draining, return_exceptions=True)
    await draining
    await task
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "completed"


@pytest.mark.unit
@pytest.mark.parametrize("agent_work", [False, True])
async def test_drain_lookup_respects_deadline_with_full_pool(
    database, monkeypatch, tmp_path, agent_work
):
    operation_id = _running_check(database, tmp_path)
    started = asyncio.Event()
    release = asyncio.Event()

    async def executor(ctx):
        started.set()
        await release.wait()
        return Outcome()

    runner = _runner(database, monkeypatch, tmp_path, executor)
    if agent_work:
        runner._agent_work["check"] = lambda db, op: True
    task = asyncio.create_task(runner.run_operation(operation_id))
    runner.running_tasks[operation_id] = task
    await _reached(started, task)
    held = await database.hold_every_connection()
    try:
        before = asyncio.get_running_loop().time()
        await runner.drain(timeout=0.05)
        assert asyncio.get_running_loop().time() - before < 0.5
        assert runner._drain_timed_out
    finally:
        held.release()
        release.set()
        await asyncio.gather(task, return_exceptions=True)
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "running"


@pytest.mark.unit
async def test_drain_classification_failure_keeps_other_local_cancel(
    database, monkeypatch, tmp_path
):
    unknown_id = _running_check(database, tmp_path)
    with Session(database.side) as seed:
        repository = Repository(
            name="other-local",
            path=str(tmp_path / "other-local"),
            encryption="none",
            compression="lz4",
        )
        seed.add(repository)
        seed.flush()
        local = enqueue(seed, "check", repository_id=repository.id, commit=False)
        local.status = "running"
        local.started_at = utc_now()
        seed.flush()
        local_id = local.id
        seed.commit()
    both_started = asyncio.Event()
    release = asyncio.Event()
    started = set()

    async def executor(ctx):
        started.add(ctx.operation_id)
        if started == {unknown_id, local_id}:
            both_started.set()
        await release.wait()
        return Outcome()

    runner = _runner(database, monkeypatch, tmp_path, executor)

    def ownership(db, op):
        if op.id == unknown_id:
            raise RuntimeError("agent lookup unavailable")
        return False

    runner._agent_work["check"] = ownership
    tasks = [
        asyncio.create_task(runner.run_operation(operation_id))
        for operation_id in (unknown_id, local_id)
    ]
    runner.running_tasks.update(zip((unknown_id, local_id), tasks))
    await _reached(both_started, tasks[0])
    draining = asyncio.create_task(runner.drain(timeout=2))
    try:
        await until(
            lambda: local_id in runner.cancel_requested,
            "unrelated local cancellation is accepted",
        )
    finally:
        release.set()
        await asyncio.gather(draining, *tasks, return_exceptions=True)
    await draining
    with Session(database.side) as check:
        assert check.get(Operation, unknown_id).status == "running"
        assert check.get(Operation, local_id).status == "cancelled"


@pytest.mark.unit
async def test_old_dispatch_does_not_adopt_reused_running_id(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    with Session(database.side) as seed:
        old = seed.get(Operation, operation_id)
        claim = {
            "kind": old.kind,
            "repository_id": old.repository_id,
            "run_id": old.run_id,
            "claimed_at": old.started_at,
        }
        seed.delete(old)
        seed.commit()
        repository = Repository(
            name="new-running-scope",
            path=str(tmp_path / "new-running-scope"),
            encryption="none",
            compression="lz4",
        )
        seed.add(repository)
        seed.flush()
        replacement = enqueue(seed, "check", repository_id=repository.id, commit=False)
        replacement.id = operation_id
        replacement.status = "running"
        replacement.started_at = utc_now()
        new_run_id = replacement.run_id
        seed.commit()

    async def executor(ctx):
        pytest.fail("the old dispatch must not execute a replacement row")

    runner = _runner(database, monkeypatch, tmp_path, executor)
    runner.cancel_requested.add(operation_id)
    await runner.run_operation(operation_id, **claim)
    assert operation_id not in runner.cancel_requested
    assert operation_id not in runner._task_identities
    with Session(database.side) as check:
        row = check.get(Operation, operation_id)
        assert (row.status, row.run_id) == ("running", new_run_id)


@pytest.mark.unit
async def test_tick_does_not_claim_reused_queued_id(database, monkeypatch, tmp_path):
    first_id = _running_check(database, tmp_path / "first")
    with Session(database.side) as seed:
        repository = Repository(
            name="second-queued-scope",
            path=str(tmp_path / "second"),
            encryption="none",
            compression="lz4",
        )
        seed.add(repository)
        seed.flush()
        second = enqueue(seed, "check", repository_id=repository.id, commit=False)
        seed.flush()
        second_id = second.id
        first = seed.get(Operation, first_id)
        first.status = "queued"
        first.started_at = None
        seed.commit()

    async def executor(ctx):
        return Outcome()

    runner = _runner(database, monkeypatch, tmp_path, executor)
    first_broadcast = asyncio.Event()
    release_broadcast = asyncio.Event()

    async def pause_first(op, db):
        if op.id == first_id and op.status == "running":
            first_broadcast.set()
            await release_broadcast.wait()

    monkeypatch.setattr(runner_module, "broadcast_operation_updated", pause_first)
    tick = asyncio.create_task(runner.tick())
    try:
        await _reached(first_broadcast, tick)
        with Session(database.side) as seed:
            seed.delete(seed.get(Operation, second_id))
            seed.commit()
            repository = Repository(
                name="new-queued-scope",
                path=str(tmp_path / "new-queued-scope"),
                encryption="none",
                compression="lz4",
            )
            seed.add(repository)
            seed.flush()
            replacement = enqueue(
                seed, "check", repository_id=repository.id, commit=False
            )
            replacement.id = second_id
            replacement_run_id = replacement.run_id
            seed.commit()
    finally:
        release_broadcast.set()
    assert await tick == 1
    await asyncio.gather(*runner.running_tasks.values())
    with Session(database.side) as check:
        row = check.get(Operation, second_id)
        assert (row.status, row.run_id) == ("queued", replacement_run_id)


@pytest.mark.unit
async def test_terminal_write_does_not_adopt_reused_id(database, monkeypatch, tmp_path):
    operation_id = _running_check(database, tmp_path)

    async def executor(ctx):
        return Outcome(status="completed", result={"old": True})

    runner = _runner(database, monkeypatch, tmp_path, executor)
    original_turn = runner_module.run_transaction_off_loop
    replaced = False
    replacement_run_id = None

    async def replace_before_terminal(db, work, *args, **kwargs):
        nonlocal replaced, replacement_run_id
        if work.__name__ == "commit_terminal" and not replaced:
            replaced = True
            with Session(database.side) as seed:
                seed.delete(seed.get(Operation, operation_id))
                seed.commit()
                repository = Repository(
                    name="terminal-replacement",
                    path=str(tmp_path / "terminal-replacement"),
                    encryption="none",
                    compression="lz4",
                )
                seed.add(repository)
                seed.flush()
                replacement = enqueue(
                    seed, "check", repository_id=repository.id, commit=False
                )
                replacement.id = operation_id
                replacement_run_id = replacement.run_id
                seed.commit()
        return await original_turn(db, work, *args, **kwargs)

    monkeypatch.setattr(
        runner_module, "run_transaction_off_loop", replace_before_terminal
    )
    await runner.run_operation(operation_id)

    assert replaced
    with Session(database.side) as check:
        row = check.get(Operation, operation_id)
        assert (row.status, row.run_id, row.result) == (
            "queued",
            replacement_run_id,
            None,
        )


@pytest.mark.unit
async def test_terminal_update_does_not_overwrite_id_reused_after_verdict(
    database, monkeypatch, tmp_path
):
    if database.kind != "sqlite":
        pytest.skip("SQLite reuses deleted operation IDs without row locks")
    operation_id = _running_check(database, tmp_path)
    armed = False
    replaced = False
    replacement_run_id = None

    async def executor(ctx):
        nonlocal armed
        armed = True
        return Outcome(status="completed", result={"old": True})

    runner = _runner(database, monkeypatch, tmp_path, executor)

    def replace_before_update(
        conn, cursor, statement, parameters, context, executemany
    ):
        nonlocal replaced, replacement_run_id
        if (
            not armed
            or replaced
            or not statement.lstrip().upper().startswith("UPDATE OPERATIONS")
        ):
            return
        replaced = True
        with Session(database.side) as seed:
            seed.delete(seed.get(Operation, operation_id))
            seed.commit()
            repository = Repository(
                name="terminal-write-replacement",
                path=str(tmp_path / "terminal-write-replacement"),
                encryption="none",
                compression="lz4",
            )
            seed.add(repository)
            seed.flush()
            replacement = enqueue(
                seed, "check", repository_id=repository.id, commit=False
            )
            replacement.id = operation_id
            replacement_run_id = replacement.run_id
            seed.commit()

    event.listen(database.engine, "before_cursor_execute", replace_before_update)
    try:
        await runner.run_operation(operation_id)
    finally:
        event.remove(database.engine, "before_cursor_execute", replace_before_update)

    assert replaced
    with Session(database.side) as check:
        row = check.get(Operation, operation_id)
        assert (row.status, row.run_id, row.result) == (
            "queued",
            replacement_run_id,
            None,
        )


@pytest.mark.unit
async def test_terminal_conditional_write_failure_preserves_success_result(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    armed = False
    failed = False

    async def executor(ctx):
        nonlocal armed
        armed = True
        return Outcome(status="completed", result={"candidates": 7})

    runner = _runner(database, monkeypatch, tmp_path, executor)

    def fail_terminal_write(conn, cursor, statement, parameters, context, executemany):
        nonlocal failed
        if (
            armed
            and not failed
            and statement.lstrip().upper().startswith("UPDATE OPERATIONS")
            and "run_id" in statement.lower()
        ):
            failed = True
            raise OperationalError(statement, parameters, Exception("write failed"))

    event.listen(database.engine, "before_cursor_execute", fail_terminal_write)
    try:
        with pytest.raises(OperationalError):
            await runner.run_operation(operation_id)
    finally:
        event.remove(database.engine, "before_cursor_execute", fail_terminal_write)
    assert failed
    assert runner.unrecorded_outcomes[operation_id].result == {"candidates": 7}
    with database.sessions() as settle:
        assert await runner.record_unrecorded_outcomes(settle) == 1
    with Session(database.side) as check:
        row = check.get(Operation, operation_id)
        assert (row.status, row.result) == ("completed", {"candidates": 7})


@pytest.mark.unit
async def test_delete_cancel_route_releases_its_connection(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path, kind="delete_archive")
    with database.sessions() as caller:

        class Runner:
            async def request_cancel(self, requested_id, **kwargs):
                assert requested_id == operation_id
                assert not session_has_connection(caller)
                return True

        monkeypatch.setattr(runner_module, "operation_runner", Runner())
        result = await archives_api.cancel_delete_job(
            operation_id,
            current_user=SimpleNamespace(role="admin"),
            db=caller,
        )
        assert result == {"message": "backend.success.archives.deletionCancelled"}


@pytest.mark.unit
async def test_backup_cancel_route_releases_its_connection(
    database, monkeypatch, tmp_path
):
    operation_id = _running_job(database, tmp_path, "backup")
    with database.sessions() as caller:

        class Runner:
            async def request_cancel(self, requested_id, **kwargs):
                assert requested_id == operation_id
                assert not session_has_connection(caller)
                raise HTTPException(status_code=418)

        monkeypatch.setattr(backup_api, "operation_runner", Runner())
        with pytest.raises(HTTPException) as error:
            await backup_api.cancel_backup_job(
                operation_id,
                SimpleNamespace(role="admin", username="admin"),
                caller,
            )
        assert error.value.status_code == 418


@pytest.mark.unit
@pytest.mark.parametrize("kind", ["backup", "restore"])
async def test_job_cancel_route_rejects_reused_id_after_runner_wait(
    database, monkeypatch, tmp_path, kind
):
    operation_id = _running_job(database, tmp_path, kind)
    api = backup_api if kind == "backup" else restore_api

    class ReplacingRunner:
        async def request_cancel(self, requested_id, **kwargs):
            assert requested_id == operation_id
            with Session(database.side) as seed:
                seed.delete(seed.get(Operation, requested_id))
                seed.commit()
                repository = Repository(
                    name=f"replacement-{kind}",
                    path=str(tmp_path / f"replacement-{kind}"),
                    encryption="none",
                    compression="lz4",
                )
                seed.add(repository)
                seed.flush()
                replacement = enqueue(
                    seed, kind, repository_id=repository.id, commit=False
                )
                replacement.id = requested_id
                replacement.status = "running"
                seed.commit()
            return False

    async def must_not_cancel(*args, **kwargs):
        pytest.fail("a replacement job must not be cancelled")

    monkeypatch.setattr(api, "operation_runner", ReplacingRunner())
    service = (
        backup_api.backup_service if kind == "backup" else restore_api.restore_service
    )
    monkeypatch.setattr(service, f"cancel_{kind}", must_not_cancel)
    with database.sessions() as caller:
        with pytest.raises(HTTPException) as error:
            if kind == "backup":
                await api.cancel_backup_job(
                    operation_id,
                    SimpleNamespace(role="admin", username="admin"),
                    caller,
                )
            else:
                await api.cancel_restore(
                    operation_id,
                    SimpleNamespace(role="admin", username="admin"),
                    caller,
                )
        assert error.value.status_code == 409
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "running"


@pytest.mark.unit
@pytest.mark.parametrize("kind", ["backup", "restore"])
async def test_job_cancel_route_commits_off_event_loop(
    database, monkeypatch, tmp_path, kind
):
    operation_id = _running_job(database, tmp_path, kind)
    api = backup_api if kind == "backup" else restore_api

    class Runner:
        async def request_cancel(self, requested_id, **kwargs):
            assert requested_id == operation_id
            return True

    async def cancel_service(job_id):
        assert job_id == operation_id
        return True

    monkeypatch.setattr(api, "operation_runner", Runner())
    service = (
        backup_api.backup_service if kind == "backup" else restore_api.restore_service
    )
    monkeypatch.setattr(service, f"cancel_{kind}", cancel_service)
    with database.sessions() as caller:
        commit = caller.commit
        commit_threads = []

        def watch_commit():
            commit_threads.append(threading.current_thread())
            return commit()

        monkeypatch.setattr(caller, "commit", watch_commit)
        if kind == "backup":
            await api.cancel_backup_job(
                operation_id,
                SimpleNamespace(role="admin", username="admin"),
                caller,
            )
        else:
            await api.cancel_restore(
                operation_id,
                SimpleNamespace(role="admin", username="admin"),
                caller,
            )
        assert commit_threads
        assert all(
            thread is not threading.current_thread() for thread in commit_threads
        )
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
@pytest.mark.parametrize("kind", ["backup", "restore"])
async def test_job_cancel_route_refuses_finalizing_local_run(
    database, monkeypatch, tmp_path, kind
):
    operation_id = _running_job(database, tmp_path, kind)
    api = backup_api if kind == "backup" else restore_api

    class Runner:
        async def request_cancel(self, requested_id, **kwargs):
            assert requested_id == operation_id
            return False

        def is_finalizing(self, requested_id):
            assert requested_id == operation_id
            return True

    async def must_not_cancel(*args, **kwargs):
        pytest.fail("a finalizing job must not be cancelled")

    monkeypatch.setattr(api, "operation_runner", Runner())
    service = (
        backup_api.backup_service if kind == "backup" else restore_api.restore_service
    )
    monkeypatch.setattr(service, f"cancel_{kind}", must_not_cancel)
    with database.sessions() as caller:
        with pytest.raises(HTTPException) as error:
            if kind == "backup":
                await api.cancel_backup_job(
                    operation_id,
                    SimpleNamespace(role="admin", username="admin"),
                    caller,
                )
            else:
                await api.cancel_restore(
                    operation_id,
                    SimpleNamespace(role="admin", username="admin"),
                    caller,
                )
        assert error.value.status_code == 409
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "running"


@pytest.mark.unit
@pytest.mark.parametrize("kind", ["backup", "restore"])
async def test_job_cancel_route_keeps_completion_after_accepted_request(
    database, monkeypatch, tmp_path, kind
):
    operation_id = _running_job(database, tmp_path, kind)
    api = backup_api if kind == "backup" else restore_api

    class Runner:
        async def request_cancel(self, requested_id, **kwargs):
            return True

    async def finish_before_cancel(job_id):
        with Session(database.side) as finisher:
            finisher.get(Operation, job_id).status = "completed"
            finisher.commit()
        return False

    monkeypatch.setattr(api, "operation_runner", Runner())
    service = (
        backup_api.backup_service if kind == "backup" else restore_api.restore_service
    )
    monkeypatch.setattr(service, f"cancel_{kind}", finish_before_cancel)
    with database.sessions() as caller:
        if kind == "backup":
            await api.cancel_backup_job(
                operation_id,
                SimpleNamespace(role="admin", username="admin"),
                caller,
            )
        else:
            await api.cancel_restore(
                operation_id,
                SimpleNamespace(role="admin", username="admin"),
                caller,
            )
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "completed"


@pytest.mark.unit
async def test_committed_queued_cancel_succeeds_when_notification_reload_fails(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    with Session(database.side) as seed:
        seed.get(Operation, operation_id).status = "queued"
        seed.commit()

    async def no_broadcast(*args, **kwargs):
        pass

    runner = _runner(database, monkeypatch, tmp_path, no_broadcast)
    updated = False
    failed = False

    def observe_update(conn, cursor, statement, parameters, context, executemany):
        nonlocal updated
        if statement.lstrip().upper().startswith("UPDATE OPERATIONS"):
            updated = True

    def reject_reload(conn, cursor, statement, parameters, context, executemany):
        nonlocal failed
        query = statement.lstrip().upper()
        if (
            updated
            and not failed
            and query.startswith("SELECT")
            and "FROM OPERATIONS" in query
        ):
            failed = True
            raise OperationalError(statement, parameters, Exception("reload failed"))

    event.listen(database.engine, "after_cursor_execute", observe_update)
    event.listen(database.engine, "before_cursor_execute", reject_reload)
    try:
        assert await runner.request_cancel(operation_id)
    finally:
        event.remove(database.engine, "after_cursor_execute", observe_update)
        event.remove(database.engine, "before_cursor_execute", reject_reload)
    assert failed
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_queued_cancel_does_not_cancel_a_reused_id(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    with Session(database.side) as seed:
        seed.get(Operation, operation_id).status = "queued"
        seed.commit()

    async def executor(ctx):
        return Outcome()

    runner = _runner(database, monkeypatch, tmp_path, executor)
    original_turn = runner_module.run_transaction_off_loop
    replaced = False
    replacement_run_id = None

    async def replace_before_write(db, work, *args, **kwargs):
        nonlocal replaced, replacement_run_id
        if work.__name__ == "commit_queued_cancel" and not replaced:
            replaced = True
            with Session(database.side) as seed:
                seed.delete(seed.get(Operation, operation_id))
                seed.commit()
                repository = Repository(
                    name="replacement",
                    path=str(tmp_path / "replacement"),
                    encryption="none",
                    compression="lz4",
                )
                seed.add(repository)
                seed.flush()
                replacement = enqueue(
                    seed, "check", repository_id=repository.id, commit=False
                )
                replacement.id = operation_id
                replacement_run_id = replacement.run_id
                seed.commit()
        return await original_turn(db, work, *args, **kwargs)

    monkeypatch.setattr(runner_module, "run_transaction_off_loop", replace_before_write)
    assert not await runner.request_cancel(operation_id)
    assert replaced
    with Session(database.side) as check:
        row = check.get(Operation, operation_id)
        assert (row.status, row.run_id) == ("queued", replacement_run_id)


@pytest.mark.unit
async def test_requeue_refresh_failure_keeps_committed_queued_row(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    async def busy(ctx):
        raise HTTPException(
            status_code=409,
            detail={"key": "backend.errors.jobs.repositoryOperationActive"},
        )

    runner = _runner(database, monkeypatch, tmp_path, busy)
    original_end = database_module.end_read_loaded
    calls = 0

    def fail_requeue_refresh(db, *keep):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("refresh failed after requeue")
        return original_end(db, *keep)

    monkeypatch.setattr(database_module, "end_read_loaded", fail_requeue_refresh)
    await runner.run_operation(operation_id)
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "queued"
    assert runner.unrecorded_outcomes == {}


@pytest.mark.unit
async def test_cancelled_task_keeps_accepted_cancel_when_requeue_write_fails(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    async def busy(ctx):
        raise HTTPException(
            status_code=409,
            detail={"key": "backend.errors.jobs.repositoryOperationActive"},
        )

    runner = _runner(database, monkeypatch, tmp_path, busy)
    update_waiting = threading.Event()
    allow_update = threading.Event()
    failed = False

    def fail_requeue(conn, cursor, statement, parameters, context, executemany):
        nonlocal failed
        if not failed and statement.lstrip().upper().startswith("UPDATE OPERATIONS"):
            update_waiting.set()
            assert allow_update.wait(5)
            failed = True
            raise OperationalError(statement, parameters, Exception("requeue failed"))

    event.listen(database.engine, "before_cursor_execute", fail_requeue)
    task = asyncio.create_task(runner.run_operation(operation_id))
    runner.running_tasks[operation_id] = task
    try:
        await until(update_waiting.is_set, "the requeue write waits")
        runner.cancel_requested.add(operation_id)
        task.cancel()
        await a_while()
        assert not task.done()
    finally:
        allow_update.set()
        try:
            await asyncio.gather(task, return_exceptions=True)
        finally:
            event.remove(database.engine, "before_cursor_execute", fail_requeue)
    assert task.cancelled()
    assert failed
    assert runner.unrecorded_outcomes[operation_id].status == "cancelled"
    with database.sessions() as settle:
        assert await runner.record_unrecorded_outcomes(settle) == 1
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_deferral_releases_update_lock_when_context_close_fails(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    async def busy(ctx):
        raise HTTPException(
            status_code=409,
            detail={"key": "backend.errors.jobs.repositoryOperationActive"},
        )

    runner = _runner(database, monkeypatch, tmp_path, busy)
    lock = runner._update_lock(operation_id)
    original_close = runner_module.OperationContext.close

    def fail_close(self):
        original_close(self)
        raise RuntimeError("log close failed")

    monkeypatch.setattr(runner_module.OperationContext, "close", fail_close)
    with pytest.raises(RuntimeError, match="log close failed"):
        await runner.run_operation(operation_id)
    assert not lock.locked()
    assert operation_id not in runner.running_tasks
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "queued"


@pytest.mark.unit
async def test_initial_terminal_read_drops_unowned_cancel_flag(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    with Session(database.side) as seed:
        seed.get(Operation, operation_id).status = "completed"
        seed.commit()

    async def no_broadcast(*args, **kwargs):
        pass

    runner = _runner(database, monkeypatch, tmp_path, no_broadcast)
    runner.cancel_requested.add(operation_id)
    await runner.run_operation(operation_id)
    assert operation_id not in runner.cancel_requested


@pytest.mark.unit
async def test_cancelled_initial_read_uses_loaded_worker_snapshot(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    async def executor(ctx):
        pytest.fail("the cancelled read must not start the executor")

    runner = _runner(database, monkeypatch, tmp_path, executor)
    original_turn = runner_module.run_transaction_off_loop
    loop_thread = threading.get_ident()
    read_finished = False

    async def cancel_after_read(db, work, *args, **kwargs):
        nonlocal read_finished
        result = await original_turn(db, work, *args, **kwargs)
        if work.__name__ == "load_operation":
            read_finished = True
            db.expire(result)
            raise asyncio.CancelledError
        return result

    def reject_loop_query(conn, cursor, statement, parameters, context, executemany):
        query = statement.lstrip().upper()
        if (
            read_finished
            and threading.get_ident() == loop_thread
            and query.startswith("SELECT")
            and "FROM OPERATIONS" in query
        ):
            raise AssertionError("initial cancellation queried on the event loop")

    monkeypatch.setattr(runner_module, "run_transaction_off_loop", cancel_after_read)
    event.listen(database.engine, "before_cursor_execute", reject_loop_query)
    try:
        with pytest.raises(asyncio.CancelledError):
            await runner.run_operation(operation_id)
    finally:
        event.remove(database.engine, "before_cursor_execute", reject_loop_query)
    assert read_finished
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_failed_dispatch_refresh_clears_pending_marker(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    with Session(database.side) as seed:
        seed.get(Operation, operation_id).status = "queued"
        seed.commit()

    async def executor(ctx):
        return Outcome()

    runner = _runner(database, monkeypatch, tmp_path, executor)
    original_refresh = Session.refresh

    def reject_claim_refresh(self, instance, *args, **kwargs):
        if isinstance(instance, Operation) and instance.id == operation_id:
            self.expire(instance)
            self.expunge(instance)
            raise RuntimeError("claim refresh failed")
        return original_refresh(self, instance, *args, **kwargs)

    monkeypatch.setattr(Session, "refresh", reject_claim_refresh)
    with pytest.raises(RuntimeError, match="claim refresh failed"):
        await runner.tick()
    assert operation_id not in runner._pending_dispatch
    assert operation_id not in runner._task_identities
    assert not await runner.request_cancel(operation_id)


@pytest.fixture(params=KINDS)
def database(request, tmp_path):
    yield from databases(request.param, tmp_path)


def _running_check(database, tmp_path, *, borg_version=1, kind="check", params=None):
    with Session(database.side) as seed:
        repository = Repository(
            name="runner-off-loop",
            path=str(tmp_path / "repository"),
            encryption="none",
            compression="lz4",
            borg_version=borg_version,
        )
        seed.add(repository)
        seed.flush()
        operation = enqueue(seed, kind, repository_id=repository.id, params=params)
        operation.status = "running"
        operation.started_at = utc_now()
        operation_id = operation.id
        seed.commit()
    return operation_id


def _runner(database, monkeypatch, tmp_path, executor, *, kind="check"):
    monkeypatch.setattr("app.config.settings.data_dir", str(tmp_path))

    async def no_broadcast(*args, **kwargs):
        return None

    monkeypatch.setattr(runner_module, "broadcast_operation_updated", no_broadcast)
    monkeypatch.setattr(runner_module, "_report_failed_operation", lambda *args: None)

    return OperationRunner(session_factory=database.sessions, registry={kind: executor})


async def _reached(checkpoint: asyncio.Event, task: asyncio.Task) -> None:
    waiter = asyncio.create_task(checkpoint.wait())
    try:
        done, _ = await asyncio.wait(
            {waiter, task}, timeout=10, return_when=asyncio.FIRST_COMPLETED
        )
        if task in done:
            await task
            pytest.fail("operation ended before reaching the checkpoint")
        if waiter not in done:
            task.cancel()
            await asyncio.wait({task}, timeout=10)
            pytest.fail("operation did not reach the checkpoint")
    finally:
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)


async def _hold_remaining_connections(database) -> Held:
    def take():
        connections = []
        try:
            for _ in range(POOL_SIZE - 1):
                connections.append(database.engine.connect())
        except BaseException:
            for connection in connections:
                connection.close()
            raise
        return connections

    connections = await asyncio.to_thread(take)
    return Held(lambda: [connection.close() for connection in connections])


def _running_job(database, tmp_path, kind):
    with Session(database.side) as seed:
        repository = Repository(
            name=f"{kind}-off-loop",
            path=str(tmp_path / "repository"),
            encryption="none",
            compression="lz4",
        )
        seed.add(repository)
        seed.flush()
        if kind == "backup":
            operation = seed_job_operation(
                seed,
                kind,
                repository_id=repository.id,
                status="running",
                started_at=utc_now(),
                params={
                    "executor": "server",
                    "archive_name": "archive",
                    "skip_hooks": True,
                },
            )
        else:
            operation = seed_job_operation(
                seed,
                kind,
                repository_id=repository.id,
                status="running",
                started_at=utc_now(),
                params={"archive_name": "archive", "paths": []},
                archive="archive",
                destination=str(tmp_path / "restored"),
                destination_type="local",
                repository_type="local",
            )
        return operation.id


@pytest.mark.unit
def test_session_connection_probe_does_not_acquire_a_connection(database):
    with database.sessions() as db:
        assert not session_has_connection(db)
        db.begin()
        assert not session_has_connection(db)
        assert database.engine.pool.checkedout() == 0
        db.connection()
        assert session_has_connection(db)
        db.rollback()
        assert not session_has_connection(db)


@pytest.mark.unit
async def test_runner_releases_its_connection_while_executor_runs(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    started = asyncio.Event()
    release = asyncio.Event()

    async def executor(ctx):
        started.set()
        await release.wait()
        return Outcome(status="failed", error_message="test verdict")

    runner = _runner(database, monkeypatch, tmp_path, executor)
    database.statements.watch_from_the_loop()
    task = asyncio.create_task(runner.run_operation(operation_id))
    try:
        await asyncio.wait_for(started.wait(), 10)
        assert database.engine.pool.checkedout() == 0
    finally:
        release.set()
        await task

    on_loop = database.statements.stop_watching()
    assert on_loop == []
    assert database.statements.checkouts_on_loop == 0
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "failed"


@pytest.mark.unit
async def test_held_connection_terminal_write_has_an_independent_worker(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path, kind="stats")
    started = asyncio.Event()
    release = asyncio.Event()

    async def executor(ctx):
        started.set()
        await release.wait()
        return Outcome(status="completed")

    runner = _runner(database, monkeypatch, tmp_path, executor, kind="stats")
    task = asyncio.create_task(runner.run_operation(operation_id))
    held = None
    entered = 0
    entry_lock = threading.Lock()

    def blocked_checkout():
        nonlocal entered
        with entry_lock:
            entered += 1
        with database.engine.connect():
            pass

    waiters = []
    try:
        await _reached(started, task)
        assert database.engine.pool.checkedout() == 1
        held = await _hold_remaining_connections(database)
        waiters = [
            asyncio.create_task(run_off_loop(blocked_checkout))
            for _ in range(_OFF_LOOP_WORKERS)
        ]
        await until(lambda: entered == _OFF_LOOP_WORKERS, "checkout workers block")
        release.set()
        await until(
            task.done, "terminal write finishes before the held pool is released"
        )
        task.result()
        assert held.still_held()
    finally:
        release.set()
        if held is not None:
            held.release()
        await asyncio.gather(task, *waiters, return_exceptions=True)
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "completed"


@pytest.mark.unit
async def test_agent_maintenance_deferral_releases_held_connection_with_workers_blocked(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    with Session(database.side) as seed:
        repository = seed.get(
            Repository, seed.get(Operation, operation_id).repository_id
        )
        repository.executor_type = "agent"
        repository.execution_target = "agent"
        seed.commit()
    started = asyncio.Event()
    release = asyncio.Event()

    async def busy(self, job_id, *, raise_busy=False):
        started.set()
        await release.wait()
        raise HTTPException(
            status_code=409,
            detail={"key": "backend.errors.jobs.repositoryOperationActive"},
        )

    monkeypatch.setattr(BorgRouter, "check", busy)
    runner = _runner(database, monkeypatch, tmp_path, run_check)
    task = asyncio.create_task(runner.run_operation(operation_id))
    held = None
    waiters = []
    entered = 0
    entry_lock = threading.Lock()

    def blocked_checkout():
        nonlocal entered
        with entry_lock:
            entered += 1
        with database.engine.connect():
            pass

    try:
        await _reached(started, task)
        assert database.engine.pool.checkedout() == 1
        held = await _hold_remaining_connections(database)
        waiters = [
            asyncio.create_task(run_off_loop(blocked_checkout))
            for _ in range(_OFF_LOOP_WORKERS)
        ]
        await until(lambda: entered == _OFF_LOOP_WORKERS, "checkout workers block")
        release.set()
        await until(task.done, "agent maintenance deferral releases its connection")
        assert held.still_held()
    finally:
        release.set()
        if held is not None:
            held.release()
        await asyncio.gather(task, *waiters, return_exceptions=True)
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "queued"


@pytest.mark.unit
async def test_late_cancel_after_agent_prune_verdict_keeps_success_and_followups(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path, kind="prune")
    with Session(database.side) as seed:
        agent = AgentMachine(
            name="worker",
            agent_id="late-prune",
            token_hash="hash",
            token_prefix="token",
            status="online",
        )
        seed.add(agent)
        seed.flush()
        repository = seed.get(
            Repository, seed.get(Operation, operation_id).repository_id
        )
        repository.executor_type = "agent"
        repository.execution_target = "agent"
        repository.agent_machine_id = agent.id
        seed.commit()

    async def completed_prune(self, job_id, *args, **kwargs):
        with Session(database.side) as finisher:
            finisher.get(Operation, operation_id).status = "completed"
            finisher.commit()

    monkeypatch.setattr(BorgRouter, "prune", completed_prune)
    monkeypatch.setattr(maintenance_executor, "_agent_finished", lambda *args: True)
    original_turn = maintenance_executor.run_transaction_off_loop
    verdict_ready = asyncio.Event()
    finish_verdict = asyncio.Event()

    async def pause_verdict(db, work, *args, **kwargs):
        result = await original_turn(db, work, *args, **kwargs)
        if isinstance(result, Outcome) and result.status == "completed":
            verdict_ready.set()
            await finish_verdict.wait()
        return result

    monkeypatch.setattr(maintenance_executor, "run_transaction_off_loop", pause_verdict)
    runner = _runner(database, monkeypatch, tmp_path, run_prune, kind="prune")

    async def followup(ctx):
        return Outcome(status="completed")

    runner._registry["archive_sync"] = followup
    runner._registry["stats"] = followup
    task = asyncio.create_task(runner.run_operation(operation_id))
    runner.running_tasks[operation_id] = task
    try:
        await _reached(verdict_ready, task)
        assert await runner.request_cancel(operation_id)
    finally:
        finish_verdict.set()
        await asyncio.gather(task, return_exceptions=True)
    await task
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "completed"
        children = (
            check.query(Operation).filter(Operation.depends_on_id == operation_id).all()
        )
        assert {(row.kind, row.status) for row in children} == {
            ("archive_sync", "queued"),
        }


@pytest.mark.unit
@pytest.mark.parametrize("hook", ["pre-restore", "post-restore"])
async def test_restore_hook_releases_held_connection_with_checkout_workers_blocked(
    database, monkeypatch, tmp_path, hook
):
    from app.services.restore_service import restore_service
    from tests.unit.test_operations_restore_executor import FakeContext

    operation_id = _running_job(database, tmp_path, "restore")
    hook_started = asyncio.Event()
    finish_hook = asyncio.Event()

    async def hooks(db, repository, hook_type, **kwargs):
        assert db.connection() is not None
        if hook_type == hook:
            hook_started.set()
            await finish_hook.wait()
        return RestoreHookResult()

    async def execute(*args, **kwargs):
        with Session(database.side) as finisher:
            finisher.get(Operation, operation_id).status = "completed"
            finisher.commit()

    monkeypatch.setattr(restore_executor, "run_restore_hooks", hooks)
    monkeypatch.setattr(restore_service, "execute_restore", execute)
    with database.sessions() as db:
        ctx = FakeContext(db, db.get(Operation, operation_id))
        task = asyncio.create_task(restore_executor.run_restore(ctx))
        held = None
        waiters = []
        try:
            await _reached(hook_started, task)
            assert database.engine.pool.checkedout() == 1
            held = await _hold_remaining_connections(database)
            entered = 0
            entry_lock = threading.Lock()

            def blocked_checkout():
                nonlocal entered
                with entry_lock:
                    entered += 1
                with database.engine.connect():
                    pass

            waiters = [
                asyncio.create_task(run_off_loop(blocked_checkout))
                for _ in range(_OFF_LOOP_WORKERS)
            ]
            await until(lambda: entered == _OFF_LOOP_WORKERS, "checkout workers block")
            finish_hook.set()
            await until(task.done, "restore hook's held connection is released")
            assert held.still_held()
            assert task.result().status == "completed"
        finally:
            finish_hook.set()
            if held is not None:
                held.release()
            await asyncio.gather(task, *waiters, return_exceptions=True)


@pytest.mark.unit
async def test_runner_first_read_waits_off_loop_for_a_connection(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    started = asyncio.Event()

    async def executor(ctx):
        started.set()
        return Outcome(status="failed", error_message="test verdict")

    runner = _runner(database, monkeypatch, tmp_path, executor)
    held = await database.hold_every_connection()
    try:
        task = asyncio.create_task(runner.run_operation(operation_id))
        await a_while()
        assert held.still_held()
        assert not started.is_set()
    finally:
        held.release()

    await task
    assert started.is_set()


@pytest.mark.unit
@pytest.mark.parametrize("status", ["running", "queued"])
async def test_cancel_lookup_waits_off_loop_or_uses_local_flag(
    database, monkeypatch, tmp_path, status
):
    operation_id = _running_check(database, tmp_path)
    if status == "queued":
        with Session(database.side) as seed:
            seed.get(Operation, operation_id).status = "queued"
            seed.commit()

    async def executor(ctx):
        return Outcome(status="failed", error_message="unused")

    runner = _runner(database, monkeypatch, tmp_path, executor)
    if status == "running":
        runner.running_tasks[operation_id] = asyncio.Future()
    held = await database.hold_every_connection()
    try:
        cancel = asyncio.create_task(runner.request_cancel(operation_id))
        await a_while()
        assert held.still_held()
        assert cancel.done() is (status == "running")
    finally:
        held.release()

    assert await cancel
    if status == "running":
        assert operation_id in runner.cancel_requested
    else:
        with Session(database.side) as check:
            assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_queued_cancel_succeeds_when_event_preparation_fails(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    with Session(database.side) as seed:
        seed.get(Operation, operation_id).status = "queued"
        seed.commit()

    async def executor(ctx):
        return Outcome(status="completed")

    runner = _runner(database, monkeypatch, tmp_path, executor)

    def fail_event(*args):
        raise OperationalError("SELECT users", {}, Exception("recipient unavailable"))

    monkeypatch.setattr(runner_module, "prepare_operation_updated", fail_event)
    assert await runner.request_cancel(operation_id)
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_cancel_after_tick_claim_before_task_registration_is_accepted(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    with Session(database.side) as seed:
        row = seed.get(Operation, operation_id)
        row.status = "queued"
        row.started_at = None
        seed.commit()
    claim_broadcast_started = asyncio.Event()
    finish_claim_broadcast = asyncio.Event()
    executor_started = asyncio.Event()
    finish_executor = asyncio.Event()

    async def executor(ctx):
        executor_started.set()
        await finish_executor.wait()
        return Outcome(status="completed")

    runner = _runner(database, monkeypatch, tmp_path, executor)

    async def broadcast_claim(op, db):
        claim_broadcast_started.set()
        await finish_claim_broadcast.wait()

    monkeypatch.setattr(runner_module, "broadcast_operation_updated", broadcast_claim)
    tick = asyncio.create_task(runner.tick())
    cancel = None
    try:
        await _reached(claim_broadcast_started, tick)
        cancel = asyncio.create_task(runner.request_cancel(operation_id))
        done, _ = await asyncio.wait({cancel}, timeout=2)
        assert cancel in done, "cancellation waited for the claim broadcast"
        assert cancel.result()
        assert operation_id in runner.cancel_requested
    finally:
        finish_claim_broadcast.set()
        await asyncio.gather(
            tick, *([cancel] if cancel is not None else []), return_exceptions=True
        )
    try:
        assert await tick == 1
        await asyncio.wait_for(executor_started.wait(), timeout=10)
        operation_task = runner.running_tasks[operation_id]
    finally:
        finish_executor.set()
    await operation_task
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_cancel_during_first_read_records_the_running_claim(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    with Session(database.side) as check:
        op = check.get(Operation, operation_id)
        claim = {
            "kind": op.kind,
            "repository_id": op.repository_id,
            "run_id": op.run_id,
            "claimed_at": op.started_at,
        }

    async def executor(ctx):
        pytest.fail("the cancelled operation must not reach its executor")

    runner = _runner(database, monkeypatch, tmp_path, executor)
    original_turn = runner_module.run_transaction_off_loop
    read_started = asyncio.Event()

    async def observe_turn(db, work, *args, **kwargs):
        if not read_started.is_set():
            read_started.set()
        return await original_turn(db, work, *args, **kwargs)

    monkeypatch.setattr(runner_module, "run_transaction_off_loop", observe_turn)
    held = await database.hold_every_connection()
    task = asyncio.create_task(runner.run_operation(operation_id, **claim))
    runner.running_tasks[operation_id] = task
    try:
        await asyncio.wait_for(read_started.wait(), 10)
        task.cancel()
        await a_while()
        assert held.still_held()
        assert not task.done()
    finally:
        held.release()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert operation_id not in runner.unrecorded_outcomes
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_runner_checkouts_legacy_executor_connection_off_loop(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path, kind="stats")
    prepared = asyncio.Event()
    proceed = asyncio.Event()
    original_turn = runner_module.run_transaction_off_loop
    turns = 0

    async def observe_turn(db, work, *args, **kwargs):
        nonlocal turns
        result = await original_turn(db, work, *args, **kwargs)
        turns += 1
        if turns == 1:
            prepared.set()
            await proceed.wait()
        return result

    monkeypatch.setattr(runner_module, "run_transaction_off_loop", observe_turn)
    queried = False

    async def executor(ctx):
        nonlocal queried
        assert ctx.db.get(Repository, ctx.repository_id) is not None
        queried = True
        return Outcome(status="failed", error_message="test verdict")

    runner = _runner(database, monkeypatch, tmp_path, executor, kind="stats")
    database.statements.watch_from_the_loop()
    task = asyncio.create_task(runner.run_operation(operation_id))
    held = None
    try:
        await _reached(prepared, task)
        held = await database.hold_every_connection()
        proceed.set()
        await a_while()
        assert held.still_held()
        assert not task.done()
    finally:
        proceed.set()
        if held is not None:
            held.release()
        await asyncio.gather(task, return_exceptions=True)
        database.statements.stop_watching()

    await task
    assert queried
    assert database.statements.checkouts_on_loop == 0
    with Session(database.side) as check:
        row = check.get(Operation, operation_id)
        assert (row.status, row.error_message) == ("failed", "test verdict")


@pytest.mark.unit
async def test_runner_terminal_write_waits_off_loop_for_a_lock(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    started = asyncio.Event()
    release = asyncio.Event()

    async def executor(ctx):
        started.set()
        await release.wait()
        return Outcome(status="failed", error_message="test verdict")

    runner = _runner(database, monkeypatch, tmp_path, executor)
    task = asyncio.create_task(runner.run_operation(operation_id))
    await _reached(started, task)
    held = None
    try:
        held = database.hold_writes(operation_id)
        release.set()
        await until(database.statements.writes_under_way, "the terminal write waits")
        await a_while()
        assert held.still_held()
    finally:
        release.set()
        if held is not None:
            held.release()
        await asyncio.gather(task, return_exceptions=True)

    await task
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "failed"


@pytest.mark.unit
async def test_cancel_during_terminal_write_keeps_the_committed_verdict(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    started = asyncio.Event()
    release = asyncio.Event()

    async def executor(ctx):
        started.set()
        await release.wait()
        return Outcome(status="failed", error_message="test verdict")

    runner = _runner(database, monkeypatch, tmp_path, executor)
    task = asyncio.create_task(runner.run_operation(operation_id))
    await _reached(started, task)
    held = None
    try:
        held = database.hold_writes(operation_id)
        release.set()
        await until(database.statements.writes_under_way, "the terminal write waits")
        task.cancel()
        await a_while()
        assert held.still_held()
        assert not task.done()
    finally:
        release.set()
        if held is not None:
            held.release()
        await asyncio.gather(task, return_exceptions=True)

    with pytest.raises(asyncio.CancelledError):
        await task
    assert runner.unrecorded_outcomes == {}
    with Session(database.side) as check:
        row = check.get(Operation, operation_id)
        assert (row.status, row.error_message) == ("failed", "test verdict")


@pytest.mark.unit
async def test_cancel_during_successful_terminal_write_keeps_followups(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path, kind="compact")
    started = asyncio.Event()
    release = asyncio.Event()

    async def executor(ctx):
        started.set()
        await release.wait()
        return Outcome(status="completed")

    runner = _runner(database, monkeypatch, tmp_path, executor, kind="compact")
    runner._registry["stats"] = executor
    task = asyncio.create_task(runner.run_operation(operation_id))
    await _reached(started, task)
    held = None
    try:
        held = database.hold_writes(operation_id)
        release.set()
        await until(database.statements.writes_under_way, "the terminal write waits")
        task.cancel()
        await a_while()
        assert held.still_held()
        assert not task.done()
    finally:
        release.set()
        if held is not None:
            held.release()
        await asyncio.gather(task, return_exceptions=True)

    with pytest.raises(asyncio.CancelledError):
        await task
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "completed"
        followups = (
            check.query(Operation).filter(Operation.depends_on_id == operation_id).all()
        )
        assert [(row.kind, row.status) for row in followups] == [("stats", "queued")]


@pytest.mark.unit
@pytest.mark.parametrize(
    "kind, followup", [("compact", "stats"), ("archive_sync", "prune_compare")]
)
async def test_successful_parent_retries_followups_after_a_failed_read(
    database, monkeypatch, tmp_path, kind, followup
):
    operation_id = _running_check(database, tmp_path, kind=kind)
    monkeypatch.setattr("app.services.prune_compare.auto_enabled", lambda db: True)

    async def executor(ctx):
        return Outcome(status="completed", result={"new": ["archive"]})

    runner = _runner(database, monkeypatch, tmp_path, executor, kind=kind)
    runner._registry[followup] = executor
    original_enqueue = runner_module.enqueue_followups
    failed = False

    def fail_once(*args, **kwargs):
        nonlocal failed
        if not failed:
            failed = True
            raise OperationalError("SELECT repository", {}, Exception("read failed"))
        return original_enqueue(*args, **kwargs)

    monkeypatch.setattr(runner_module, "enqueue_followups", fail_once)
    with pytest.raises(OperationalError):
        await runner.run_operation(operation_id)
    assert failed
    assert runner.unrecorded_outcomes[operation_id].status == "completed"
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "completed"
        assert (
            check.query(Operation)
            .filter(Operation.depends_on_id == operation_id)
            .count()
            == 0
        )

    with database.sessions() as settle:
        assert await runner.record_unrecorded_outcomes(settle) == 1
    with Session(database.side) as check:
        followups = (
            check.query(Operation).filter(Operation.depends_on_id == operation_id).all()
        )
        assert [(row.kind, row.status) for row in followups] == [(followup, "queued")]


@pytest.mark.unit
async def test_followup_retry_does_not_rewrite_committed_parent(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path, kind="compact")

    async def executor(ctx):
        return Outcome(status="completed", result={"stats": {"size": 7}})

    runner = _runner(database, monkeypatch, tmp_path, executor, kind="compact")
    runner._registry["stats"] = executor
    enqueue_followups = runner_module.enqueue_followups
    failed = False

    def fail_first_followup(*args, **kwargs):
        nonlocal failed
        if not failed:
            failed = True
            raise OperationalError("SELECT repository", {}, Exception("read failed"))
        return enqueue_followups(*args, **kwargs)

    monkeypatch.setattr(runner_module, "enqueue_followups", fail_first_followup)
    with pytest.raises(OperationalError):
        await runner.run_operation(operation_id)
    assert runner.unrecorded_outcomes[operation_id].result == {"stats": {"size": 7}}

    def reject_parent_rewrite(
        conn, cursor, statement, parameters, context, executemany
    ):
        if statement.lstrip().upper().startswith("UPDATE OPERATIONS"):
            raise ValueError("a committed parent must not be rewritten")

    event.listen(database.engine, "before_cursor_execute", reject_parent_rewrite)
    try:
        with database.sessions() as settle:
            assert await runner.record_unrecorded_outcomes(settle) == 1
    finally:
        event.remove(database.engine, "before_cursor_execute", reject_parent_rewrite)
    with Session(database.side) as check:
        parent = check.get(Operation, operation_id)
        assert (parent.status, parent.result) == (
            "completed",
            {"stats": {"size": 7}},
        )
        children = (
            check.query(Operation).filter(Operation.depends_on_id == operation_id).all()
        )
        assert [(row.kind, row.status) for row in children] == [("stats", "queued")]


@pytest.mark.unit
async def test_successful_parent_retries_followups_when_post_commit_refresh_fails(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path, kind="compact")

    async def executor(ctx):
        return Outcome(status="completed")

    runner = _runner(database, monkeypatch, tmp_path, executor, kind="compact")
    runner._registry["stats"] = executor
    original_sessions = database.sessions
    armed = False
    failed = False
    terminal_write_seen = False

    def sessions(**options):
        db = original_sessions(**options)
        commit = db.commit

        def after_terminal_commit():
            nonlocal armed
            commit()
            if terminal_write_seen:
                armed = True

        db.commit = after_terminal_commit
        return db

    def fail_refresh(conn, cursor, statement, parameters, context, executemany):
        nonlocal failed, terminal_write_seen
        if statement.lstrip().upper().startswith(
            "UPDATE OPERATIONS"
        ) and "completed" in str(parameters):
            terminal_write_seen = True
        if armed and not failed and statement.lstrip().upper().startswith("SELECT"):
            failed = True
            raise OperationalError(statement, parameters, Exception("refresh failed"))

    sessions.kw = original_sessions.kw
    runner._session_factory = sessions
    event.listen(database.engine, "before_cursor_execute", fail_refresh)
    try:
        with pytest.raises(OperationalError):
            await runner.run_operation(operation_id)
    finally:
        event.remove(database.engine, "before_cursor_execute", fail_refresh)
    assert failed
    assert runner.unrecorded_outcomes[operation_id].status == "completed"
    with original_sessions() as settle:
        assert await runner.record_unrecorded_outcomes(settle) == 1
    with Session(database.side) as check:
        children = (
            check.query(Operation).filter(Operation.depends_on_id == operation_id).all()
        )
        assert [(row.kind, row.status) for row in children] == [("stats", "queued")]


@pytest.mark.unit
async def test_user_cancel_during_terminal_write_refuses_without_waiting(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path, kind="compact")
    started = asyncio.Event()
    release = asyncio.Event()

    async def executor(ctx):
        started.set()
        await release.wait()
        return Outcome(status="completed")

    runner = _runner(database, monkeypatch, tmp_path, executor, kind="compact")
    runner._registry["stats"] = executor
    task = asyncio.create_task(runner.run_operation(operation_id))
    runner.running_tasks[operation_id] = task
    await _reached(started, task)
    held = None
    try:
        held = database.hold_writes(operation_id)
        release.set()
        await until(database.statements.writes_under_way, "the terminal write waits")
        with database.sessions() as caller:
            assert caller.get(Operation, operation_id).status == "running"
            cancel = asyncio.create_task(runner.request_cancel(operation_id))
            await a_while()
            assert held.still_held()
            assert cancel.done()
            assert cancel.result() is False
    finally:
        release.set()
        if held is not None:
            held.release()
        await asyncio.gather(task, return_exceptions=True)

    await task
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "completed"
        followups = (
            check.query(Operation).filter(Operation.depends_on_id == operation_id).all()
        )
        assert [(row.kind, row.status) for row in followups] == [("stats", "queued")]


@pytest.mark.unit
async def test_failed_terminal_write_keeps_the_outcome_for_the_next_tick(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    async def executor(ctx):
        return Outcome(status="failed", error_message="test verdict")

    runner = _runner(database, monkeypatch, tmp_path, executor)
    failed = False

    def fail_once(conn, cursor, statement, parameters, context, executemany):
        nonlocal failed
        if not failed and statement.lstrip().upper().startswith("UPDATE OPERATIONS"):
            failed = True
            raise OperationalError(statement, parameters, Exception("write failed"))

    event.listen(database.engine, "before_cursor_execute", fail_once)
    try:
        with pytest.raises(OperationalError):
            await runner.run_operation(operation_id)
    finally:
        event.remove(database.engine, "before_cursor_execute", fail_once)

    assert failed
    pending = runner.unrecorded_outcomes[operation_id]
    assert (pending.status, pending.error_message) == ("failed", "test verdict")
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "running"


@pytest.mark.unit
async def test_cancel_during_deferral_write_keeps_the_queued_row(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    async def busy(ctx):
        raise HTTPException(
            status_code=409,
            detail={"key": "backend.errors.jobs.repositoryOperationActive"},
        )

    runner = _runner(database, monkeypatch, tmp_path, busy)
    held = database.hold_writes(operation_id)
    task = asyncio.create_task(runner.run_operation(operation_id))
    try:
        await until(database.statements.writes_under_way, "the deferral write waits")
        task.cancel()
        await a_while()
        assert held.still_held()
        assert not task.done()
    finally:
        held.release()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert runner.unrecorded_outcomes == {}
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "queued"


@pytest.mark.unit
async def test_user_cancel_survives_task_cancel_during_deferral_write(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    async def busy(ctx):
        raise HTTPException(
            status_code=409,
            detail={"key": "backend.errors.jobs.repositoryOperationActive"},
        )

    runner = _runner(database, monkeypatch, tmp_path, busy)
    held = database.hold_writes(operation_id)
    task = asyncio.create_task(runner.run_operation(operation_id))
    runner.running_tasks[operation_id] = task
    try:
        await until(database.statements.writes_under_way, "the deferral write waits")
        cancel = asyncio.create_task(runner.request_cancel(operation_id))
        await a_while()
        assert await cancel
        assert operation_id in runner.cancel_requested
        task.cancel()
        assert held.still_held()
    finally:
        held.release()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert await cancel
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_cancel_accepted_before_deferral_commit_survives_task_cancel(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    async def busy(ctx):
        raise HTTPException(
            status_code=409,
            detail={"key": "backend.errors.jobs.repositoryOperationActive"},
        )

    runner = _runner(database, monkeypatch, tmp_path, busy)
    update_waiting = threading.Event()
    allow_update = threading.Event()
    blocked = False

    def block_deferral(conn, cursor, statement, parameters, context, executemany):
        nonlocal blocked
        if not blocked and statement.lstrip().upper().startswith("UPDATE OPERATIONS"):
            blocked = True
            update_waiting.set()
            assert allow_update.wait(5)

    event.listen(database.engine, "before_cursor_execute", block_deferral)
    task = asyncio.create_task(runner.run_operation(operation_id))
    runner.running_tasks[operation_id] = task
    try:
        await until(update_waiting.is_set, "the deferral write waits")
        cancel = asyncio.create_task(runner.request_cancel(operation_id))
        await a_while()
        assert await cancel
        assert operation_id in runner.cancel_requested
        task.cancel()
        allow_update.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await cancel
    finally:
        allow_update.set()
        event.remove(database.engine, "before_cursor_execute", block_deferral)

    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_drain_timeout_includes_a_blocked_terminal_write(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    started = asyncio.Event()
    release = asyncio.Event()

    async def executor(ctx):
        started.set()
        await release.wait()
        return Outcome(status="failed", error_message="test verdict")

    runner = _runner(database, monkeypatch, tmp_path, executor)
    task = asyncio.create_task(runner.run_operation(operation_id))
    runner.running_tasks[operation_id] = task
    await _reached(started, task)
    held = None
    try:
        held = database.hold_writes(operation_id)
        release.set()
        await until(database.statements.writes_under_way, "the terminal write waits")
        runner.stop()
        await runner.drain(timeout=0.05)
        assert held.still_held()
        assert runner._drain_timed_out
    finally:
        release.set()
        if held is not None:
            held.release()
        await asyncio.gather(task, return_exceptions=True)
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.unit
async def test_drain_timeout_includes_a_blocked_deferral_write(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    async def busy(ctx):
        raise HTTPException(
            status_code=409,
            detail={"key": "backend.errors.jobs.repositoryOperationActive"},
        )

    runner = _runner(database, monkeypatch, tmp_path, busy)
    held = database.hold_writes(operation_id)
    task = asyncio.create_task(runner.run_operation(operation_id))
    runner.running_tasks[operation_id] = task
    try:
        await until(database.statements.writes_under_way, "the deferral write waits")
        runner.stop()
        await runner.drain(timeout=0.05)
        assert held.still_held()
        assert runner._drain_timed_out
    finally:
        held.release()
    with pytest.raises(asyncio.CancelledError):
        await task
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_user_cancel_during_deferral_write_cancels_the_queued_row(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    async def busy(ctx):
        raise HTTPException(
            status_code=409,
            detail={"key": "backend.errors.jobs.repositoryOperationActive"},
        )

    runner = _runner(database, monkeypatch, tmp_path, busy)
    held = database.hold_writes(operation_id)
    task = asyncio.create_task(runner.run_operation(operation_id))
    runner.running_tasks[operation_id] = task
    try:
        await until(database.statements.writes_under_way, "the deferral write waits")
        cancel = asyncio.create_task(runner.request_cancel(operation_id))
        await a_while()
        assert await cancel
        assert operation_id in runner.cancel_requested
        assert held.still_held()
    finally:
        held.release()

    await task
    assert await cancel
    assert runner.cancel_requested == set()
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_cancel_refuses_while_exhausted_deferral_finalizes_under_lock(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    monkeypatch.setattr(runner_module, "MAX_DEFERRALS", 0)

    async def busy(ctx):
        raise HTTPException(
            status_code=409,
            detail={"key": "backend.errors.jobs.repositoryOperationActive"},
        )

    runner = _runner(database, monkeypatch, tmp_path, busy)
    terminal_waiting = threading.Event()
    allow_terminal = threading.Event()
    writes = 0

    def block_terminal(conn, cursor, statement, parameters, context, executemany):
        nonlocal writes
        if statement.lstrip().upper().startswith("UPDATE OPERATIONS"):
            writes += 1
            if writes == 1:
                terminal_waiting.set()
                assert allow_terminal.wait(5)

    event.listen(database.engine, "before_cursor_execute", block_terminal)
    task = asyncio.create_task(runner.run_operation(operation_id))
    runner.running_tasks[operation_id] = task
    held = None
    try:
        await until(
            lambda: terminal_waiting.is_set() or task.done(),
            "the exhausted deferral reaches its terminal write",
        )
        if task.done():
            await task
            pytest.fail("operation ended before its terminal write blocked")
        held = Held(allow_terminal.set)
        assert operation_id in runner._finalizing
        assert not await runner.request_cancel(operation_id)
        assert held.still_held(), "cancel waited for the terminal writer's lock"
    finally:
        allow_terminal.set()
        if held is not None:
            held.release()
        try:
            await task
        finally:
            event.remove(database.engine, "before_cursor_execute", block_terminal)
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "failed"


@pytest.mark.unit
async def test_deferred_queued_event_precedes_a_later_cancel_event(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    async def busy(ctx):
        raise HTTPException(
            status_code=409,
            detail={"key": "backend.errors.jobs.repositoryOperationActive"},
        )

    runner = _runner(database, monkeypatch, tmp_path, busy)
    queued_prepared = asyncio.Event()
    release_queued = asyncio.Event()
    delivered = []

    async def deliver_prepared(prepared, operation_id):
        status = prepared[0]["status"]
        if status == "queued":
            queued_prepared.set()
            await release_queued.wait()
        delivered.append(status)

    async def deliver_direct(op, db):
        delivered.append(op.status)

    monkeypatch.setattr(
        runner_module, "broadcast_prepared_operation_updated", deliver_prepared
    )
    monkeypatch.setattr(runner_module, "broadcast_operation_updated", deliver_direct)
    task = asyncio.create_task(runner.run_operation(operation_id))
    runner.running_tasks[operation_id] = task
    cancel = None
    try:
        await asyncio.wait_for(queued_prepared.wait(), 10)
        cancel = asyncio.create_task(runner.request_cancel(operation_id))
        done, _ = await asyncio.wait({cancel}, timeout=2)
        assert cancel in done, "cancellation waited for queued notification"
        assert cancel.result()
        assert operation_id in runner.cancel_requested
        assert delivered == []
    finally:
        release_queued.set()
        await asyncio.gather(
            task, *([cancel] if cancel is not None else []), return_exceptions=True
        )

    await task
    assert await cancel
    assert delivered == ["queued", "cancelled"]


@pytest.mark.unit
@pytest.mark.parametrize("kind", ["check", "history_index"])
async def test_failed_cancel_after_deferral_is_retried_before_redispatch(
    database, monkeypatch, tmp_path, kind
):
    operation_id = _running_check(database, tmp_path, kind=kind)

    async def busy(ctx):
        raise HTTPException(
            status_code=409,
            detail={"key": "backend.errors.jobs.repositoryOperationActive"},
        )

    runner = _runner(database, monkeypatch, tmp_path, busy, kind=kind)
    updates = 0

    def fail_second_update(conn, cursor, statement, parameters, context, executemany):
        nonlocal updates
        if statement.lstrip().upper().startswith("UPDATE OPERATIONS"):
            updates += 1
            if updates == 2:
                raise OperationalError(statement, parameters, Exception("write failed"))

    event.listen(database.engine, "before_cursor_execute", fail_second_update)
    try:
        held = database.hold_writes(operation_id)
        task = asyncio.create_task(runner.run_operation(operation_id))
        runner.running_tasks[operation_id] = task
        try:
            await until(
                database.statements.writes_under_way, "the deferral write waits"
            )
            runner.cancel_requested.add(operation_id)
        finally:
            held.release()
        with pytest.raises(OperationalError):
            await task
    finally:
        event.remove(database.engine, "before_cursor_execute", fail_second_update)
    assert updates == 2
    assert runner.unrecorded_outcomes[operation_id].status == "cancelled"
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "queued"
        row = check.get(Operation, operation_id)
        row.params = {**(row.params or {}), "deferred_until": 0}
        check.commit()

    async def retry_still_blocked(db):
        return 0

    with monkeypatch.context() as patched:
        patched.setattr(runner, "record_unrecorded_outcomes", retry_still_blocked)
        assert await runner.tick() == 0
        assert runner.running_tasks == {}
    with database.sessions() as settle:
        assert await runner.record_unrecorded_outcomes(settle) == 1
    assert runner.unrecorded_outcomes == {}
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_requeue_failure_keeps_an_accepted_cancellation(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    async def busy(ctx):
        raise HTTPException(
            status_code=409,
            detail={"key": "backend.errors.jobs.repositoryOperationActive"},
        )

    runner = _runner(database, monkeypatch, tmp_path, busy)
    original_turn = runner_module.run_transaction_off_loop
    prepared = asyncio.Event()
    proceed = asyncio.Event()

    async def observe_turn(db, work, *args, **kwargs):
        if work.__name__ == "defer_if_possible":
            prepared.set()
            await proceed.wait()
        return await original_turn(db, work, *args, **kwargs)

    monkeypatch.setattr(runner_module, "run_transaction_off_loop", observe_turn)
    failed = False

    def fail_requeue(conn, cursor, statement, parameters, context, executemany):
        nonlocal failed
        if not failed and statement.lstrip().upper().startswith("UPDATE OPERATIONS"):
            failed = True
            raise OperationalError(statement, parameters, Exception("write failed"))

    event.listen(database.engine, "before_cursor_execute", fail_requeue)
    try:
        task = asyncio.create_task(runner.run_operation(operation_id))
        runner.running_tasks[operation_id] = task
        await asyncio.wait_for(prepared.wait(), 10)
        runner.cancel_requested.add(operation_id)
        proceed.set()
        await task
    finally:
        proceed.set()
        event.remove(database.engine, "before_cursor_execute", fail_requeue)

    assert failed
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_deferred_cancel_does_not_refresh_after_requeue_commit(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    async def busy(ctx):
        raise HTTPException(
            status_code=409,
            detail={"key": "backend.errors.jobs.repositoryOperationActive"},
        )

    runner = _runner(database, monkeypatch, tmp_path, busy)
    updates = 0
    refreshed = False

    def count_update(conn, cursor, statement, parameters, context, executemany):
        nonlocal updates
        if statement.lstrip().upper().startswith("UPDATE OPERATIONS"):
            updates += 1

    def reject_refresh(conn, cursor, statement, parameters, context, executemany):
        nonlocal refreshed
        query = statement.lstrip().upper()
        if updates == 1 and query.startswith("SELECT") and "FROM OPERATIONS" in query:
            refreshed = True
            raise OperationalError(statement, parameters, Exception("refresh failed"))

    event.listen(database.engine, "after_cursor_execute", count_update)
    event.listen(database.engine, "before_cursor_execute", reject_refresh)
    try:
        held = database.hold_writes(operation_id)
        task = asyncio.create_task(runner.run_operation(operation_id))
        runner.running_tasks[operation_id] = task
        try:
            await until(
                database.statements.writes_under_way, "the deferral write waits"
            )
            runner.cancel_requested.add(operation_id)
        finally:
            held.release()
        await task
    finally:
        event.remove(database.engine, "after_cursor_execute", count_update)
        event.remove(database.engine, "before_cursor_execute", reject_refresh)
    assert updates == 2
    assert not refreshed
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "cancelled"


@pytest.mark.unit
async def test_runner_event_is_scoped_without_a_query_on_the_loop(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    with Session(database.side) as seed:
        admin = User(username="admin", password_hash="x", role="admin")
        viewer = User(username="viewer", password_hash="x", role="viewer")
        seed.add_all((admin, viewer))
        seed.commit()
        admin_id, viewer_id = admin.id, viewer.id

    class Manager:
        connections = {str(admin_id): object(), str(viewer_id): object()}

        def __init__(self):
            self.recipients = []

        async def broadcast_event(self, event_type, data, user_id=None):
            assert event_type == "operation.updated"
            assert data["id"] == operation_id
            self.recipients.append(user_id)

    manager = Manager()
    monkeypatch.setattr(operation_events, "event_manager", manager)

    async def executor(ctx):
        return Outcome(status="failed", error_message="test verdict")

    runner = _runner(database, monkeypatch, tmp_path, executor)
    database.statements.watch_from_the_loop()
    await runner.run_operation(operation_id)
    assert database.statements.stop_watching() == []
    assert manager.recipients == [str(admin_id)]


@pytest.mark.unit
async def test_executor_failure_logs_without_refreshing_an_expired_row_on_loop(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)

    async def executor(ctx):
        ctx.db.expire(ctx.operation)
        raise RuntimeError("executor failed")

    runner = _runner(database, monkeypatch, tmp_path, executor)
    database.statements.watch_from_the_loop()
    await runner.run_operation(operation_id)
    assert database.statements.stop_watching() == []
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "failed"


@pytest.mark.unit
@pytest.mark.parametrize("borg_version", [1, 2])
@pytest.mark.parametrize(
    "kind, executor",
    [
        ("check", run_check),
        ("prune", run_prune),
        ("compact", run_compact),
        ("delete_archive", run_delete_archive),
    ],
)
async def test_maintenance_shell_releases_connection_before_borg(
    database, monkeypatch, tmp_path, borg_version, kind, executor
):
    params = {"archive_name": "archive"} if kind == "delete_archive" else None
    operation_id = _running_check(
        database, tmp_path, borg_version=borg_version, kind=kind, params=params
    )
    started = asyncio.Event()
    release = asyncio.Event()

    async def during_borg(router, job_id, *args, **kwargs):
        started.set()
        await release.wait()

    monkeypatch.setattr(BorgRouter, kind, during_borg)
    runner = _runner(database, monkeypatch, tmp_path, executor, kind=kind)
    database.statements.watch_from_the_loop()
    task = asyncio.create_task(runner.run_operation(operation_id))
    try:
        await asyncio.wait_for(started.wait(), 10)
        assert database.engine.pool.checkedout() == 0
    finally:
        release.set()
        await task
    assert database.statements.stop_watching() == []


@pytest.mark.unit
async def test_borg1_delete_cancellation_waits_for_pool_off_loop(database, tmp_path):
    from app.services.delete_archive_service import delete_archive_service

    operation_id = _running_check(
        database,
        tmp_path,
        kind="delete_archive",
        params={"archive_name": "archive"},
    )
    with database.sessions() as db:
        held = await database.hold_every_connection()
        database.statements.watch_from_the_loop()
        task = asyncio.create_task(
            delete_archive_service.cancel_delete(operation_id, db)
        )
        try:
            await a_while()
            assert held.still_held(), "cancellation blocked the event loop on checkout"
            assert not task.done()
            assert database.statements.checkouts_on_loop == 0
        finally:
            held.release()
            await task
            database.statements.stop_watching()


@pytest.mark.unit
async def test_borg1_delete_cancel_does_not_replace_a_completed_row(database, tmp_path):
    from app.services.delete_archive_service import delete_archive_service

    operation_id = _running_check(
        database,
        tmp_path,
        kind="delete_archive",
        params={"archive_name": "archive"},
    )
    with database.sessions() as db:
        stale = db.get(Operation, operation_id)
        db.rollback()
        with Session(database.side) as finisher:
            finisher.get(Operation, operation_id).status = "completed"
            finisher.commit()
        # The worker may have observed `running` before the service's commit.
        set_committed_value(stale, "status", "running")
        with pytest.raises(ValueError, match="not running"):
            await delete_archive_service.cancel_delete(operation_id, db)
    with Session(database.side) as check:
        assert check.get(Operation, operation_id).status == "completed"


@pytest.mark.unit
@pytest.mark.parametrize("cancel_during_cleanup", [False, True])
async def test_maintenance_waits_for_canceller_worker_before_verdict(
    database, monkeypatch, tmp_path, cancel_during_cleanup
):
    from app.services.delete_archive_service import delete_archive_service

    operation_id = _running_check(
        database,
        tmp_path,
        kind="delete_archive",
        params={"archive_name": "archive"},
    )
    borg_started = asyncio.Event()
    finish_borg = asyncio.Event()
    cancel_worker_started = threading.Event()
    finish_cancel_worker = threading.Event()

    async def cancel_delete(job_id, db):
        assert job_id == operation_id

        def finish():
            cancel_worker_started.set()
            assert finish_cancel_worker.wait(5)
            assert db.get(Operation, job_id) is not None
            return True

        return await run_off_loop(finish)

    async def during_borg(router, job_id, *args, **kwargs):
        borg_started.set()
        await finish_borg.wait()

    monkeypatch.setattr(delete_archive_service, "cancel_delete", cancel_delete)
    monkeypatch.setattr(BorgRouter, "delete_archive", during_borg)
    runner = _runner(
        database, monkeypatch, tmp_path, run_delete_archive, kind="delete_archive"
    )
    runner.cancel_requested.add(operation_id)
    task = asyncio.create_task(runner.run_operation(operation_id))
    try:
        await _reached(borg_started, task)
        await until(cancel_worker_started.is_set, "the canceller worker starts")
        finish_borg.set()
        await a_while()
        assert not task.done(), "verdict reused the session before cancellation ended"
        with Session(database.side) as check:
            assert check.get(Operation, operation_id).status == "running"
        if cancel_during_cleanup:
            task.cancel()
            await a_while()
            assert not task.done(), "cancellation abandoned the active DB worker"
            with Session(database.side) as check:
                assert check.get(Operation, operation_id).status == "running"
    finally:
        finish_borg.set()
        finish_cancel_worker.set()
        outcome = await asyncio.gather(task, return_exceptions=True)
    if cancel_during_cleanup:
        assert isinstance(outcome[0], asyncio.CancelledError)
    else:
        assert outcome == [None]


@pytest.mark.unit
async def test_agent_maintenance_checkout_waits_off_loop(
    database, monkeypatch, tmp_path
):
    operation_id = _running_check(database, tmp_path)
    with Session(database.side) as seed:
        repository = seed.get(
            Repository, seed.get(Operation, operation_id).repository_id
        )
        repository.executor_type = "agent"
        repository.execution_target = "agent"
        seed.commit()

    ctx_ref = {}
    original_load = maintenance_executor._load_repository

    def remember_context(ctx):
        ctx_ref["ctx"] = ctx
        return original_load(ctx)

    monkeypatch.setattr(maintenance_executor, "_load_repository", remember_context)

    queried = False

    async def check(router, job_id, *, raise_busy=False):
        nonlocal queried
        ctx = ctx_ref["ctx"]
        assert ctx.db.get(Repository, ctx.repository_id) is not None
        queried = True

    monkeypatch.setattr(BorgRouter, "check", check)
    original_turn = maintenance_executor.run_transaction_off_loop
    prepared = asyncio.Event()
    proceed = asyncio.Event()
    turns = 0

    async def observe_turn(db, work, *args, **kwargs):
        nonlocal turns
        result = await original_turn(db, work, *args, **kwargs)
        turns += 1
        if turns == 1:
            prepared.set()
            await proceed.wait()
        return result

    monkeypatch.setattr(maintenance_executor, "run_transaction_off_loop", observe_turn)
    runner = _runner(database, monkeypatch, tmp_path, run_check)
    database.statements.watch_from_the_loop()
    task = asyncio.create_task(runner.run_operation(operation_id))
    held = None
    try:
        await _reached(prepared, task)
        held = await database.hold_every_connection()
        proceed.set()
        await a_while()
        assert held.still_held()
        assert not task.done()
    finally:
        proceed.set()
        if held is not None:
            held.release()
        await asyncio.gather(task, return_exceptions=True)
        database.statements.stop_watching()

    await task
    assert queried
    assert database.statements.checkouts_on_loop == 0


@pytest.mark.unit
@pytest.mark.parametrize("kind", ["backup", "restore"])
async def test_backup_or_restore_shell_releases_connection_before_borg(
    database, monkeypatch, tmp_path, kind
):
    operation_id = _running_job(database, tmp_path, kind)
    started = asyncio.Event()
    release = asyncio.Event()

    if kind == "backup":
        from app.services.backup_service import backup_service

        async def execute(*args, **kwargs):
            started.set()
            await release.wait()

        monkeypatch.setattr(backup_service, "execute_backup", execute)
        executor = backup_executor.run_backup
    else:
        from app.services.restore_service import restore_service

        async def execute(*args, **kwargs):
            started.set()
            await release.wait()

        async def no_hooks(*args, **kwargs):
            return RestoreHookResult()

        monkeypatch.setattr(restore_service, "execute_restore", execute)
        monkeypatch.setattr(restore_executor, "run_restore_hooks", no_hooks)
        executor = restore_executor.run_restore

    runner = _runner(database, monkeypatch, tmp_path, executor, kind=kind)
    database.statements.watch_from_the_loop()
    task = asyncio.create_task(runner.run_operation(operation_id))
    try:
        await asyncio.wait_for(started.wait(), 10)
        assert database.engine.pool.checkedout() == 0
    finally:
        release.set()
        await task
    assert database.statements.stop_watching() == []


@pytest.mark.unit
@pytest.mark.parametrize("agent", [False, True])
async def test_restore_hook_checkout_waits_off_loop(
    database, monkeypatch, tmp_path, agent
):
    operation_id = _running_job(database, tmp_path, "restore")
    from app.services.restore_service import restore_service
    from app.database.models import RepositoryScript

    if agent:
        with Session(database.side) as seed:
            repository = seed.get(
                Repository, seed.get(Operation, operation_id).repository_id
            )
            repository.executor_type = "agent"
            repository.execution_target = "agent"
            seed.commit()

    hook_calls = 0

    async def hook_query(db, repository, *args, **kwargs):
        nonlocal hook_calls
        db.query(RepositoryScript).count()
        hook_calls += 1
        return RestoreHookResult()

    monkeypatch.setattr(restore_executor, "run_restore_hooks", hook_query)

    async def execute(*args, **kwargs):
        return None

    monkeypatch.setattr(restore_service, "execute_restore", execute)
    original_turn = restore_executor.run_transaction_off_loop
    prepared = asyncio.Event()
    proceed = asyncio.Event()
    turns = 0

    async def observe_turn(db, work, *args, **kwargs):
        nonlocal turns
        result = await original_turn(db, work, *args, **kwargs)
        turns += 1
        if turns == 2:
            prepared.set()
            await proceed.wait()
        return result

    monkeypatch.setattr(restore_executor, "run_transaction_off_loop", observe_turn)
    runner = _runner(
        database, monkeypatch, tmp_path, restore_executor.run_restore, kind="restore"
    )
    database.statements.watch_from_the_loop()
    task = asyncio.create_task(runner.run_operation(operation_id))
    held = None
    try:
        await _reached(prepared, task)
        held = await database.hold_every_connection()
        proceed.set()
        await a_while()
        assert held.still_held()
        assert not task.done()
    finally:
        proceed.set()
        if held is not None:
            held.release()
        await asyncio.gather(task, return_exceptions=True)
        database.statements.stop_watching()
    await task
    assert hook_calls >= 1
    assert database.statements.checkouts_on_loop == 0


@pytest.mark.unit
async def test_agent_backup_checkout_waits_off_loop(database, monkeypatch, tmp_path):
    operation_id = _running_job(database, tmp_path, "backup")
    from app.database.models import RepositoryScript

    with Session(database.side) as seed:
        repository = seed.get(
            Repository, seed.get(Operation, operation_id).repository_id
        )
        repository.executor_type = "agent"
        repository.execution_target = "agent"
        seed.commit()

    queried = False

    async def agent_backup(ctx, job, repository, params):
        nonlocal queried
        ctx.db.query(RepositoryScript).count()
        queried = True

    monkeypatch.setattr(backup_executor, "_run_agent_backup", agent_backup)
    original_turn = backup_executor.run_transaction_off_loop
    prepared = asyncio.Event()
    proceed = asyncio.Event()
    turns = 0

    async def observe_turn(db, work, *args, **kwargs):
        nonlocal turns
        result = await original_turn(db, work, *args, **kwargs)
        turns += 1
        if turns == 2:
            prepared.set()
            await proceed.wait()
        return result

    monkeypatch.setattr(backup_executor, "run_transaction_off_loop", observe_turn)
    runner = _runner(
        database, monkeypatch, tmp_path, backup_executor.run_backup, kind="backup"
    )
    database.statements.watch_from_the_loop()
    task = asyncio.create_task(runner.run_operation(operation_id))
    held = None
    try:
        await _reached(prepared, task)
        held = await database.hold_every_connection()
        proceed.set()
        await a_while()
        assert held.still_held()
        assert not task.done()
    finally:
        proceed.set()
        if held is not None:
            held.release()
        await asyncio.gather(task, return_exceptions=True)
        database.statements.stop_watching()
    await task
    assert queried
    assert database.statements.checkouts_on_loop == 0
