"""NightShiftWorkflow definition + single-attempt execution scheduling."""

from __future__ import annotations

import importlib.util
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from services.night_shift.contracts import canonical_json_bytes
from services.night_shift.store import NightShiftStore


def _grant_dict() -> dict:
    return {
        "format": "obo-execution-grant-v1",
        "task_kind": "REPOSITORY_CODE_TASK",
        "task_id": "a" * 64,
        "external_work_unit_ref": "repo://example",
        "external_work_unit_revision": "rev-1",
        "executor_class": "OPENCOMPANY",
        "execution_id": "exec-1",
        "fresh_admission_required": True,
        "single_use": True,
        "replayable_after_terminal_state": False,
    }


def _grant_bytes() -> bytes:
    return canonical_json_bytes(_grant_dict())


@pytest.fixture
async def night_database(monkeypatch):
    monkeypatch.setenv("RESERVATION_TTL_SECONDS", "60")
    module_name = f"tests._real_night_shift_wf_db_{uuid.uuid4().hex}"
    spec = importlib.util.spec_from_file_location(
        module_name,
        Path(__file__).resolve().parents[2] / "core" / "database.py",
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)

    db_path = Path.cwd() / f".night-shift-wf-{uuid.uuid4().hex}.db"
    database = module.Database(
        SimpleNamespace(
            database_url=f"sqlite+aiosqlite:///{db_path.as_posix()}",
            database_echo=False,
            database_pool_size=5,
            database_max_overflow=5,
        )
    )
    await database.startup()
    await NightShiftStore(database).migrate_reservation_schema()
    try:
        yield database
    finally:
        await database.shutdown()
        sys.modules.pop(module_name, None)
        for candidate in (
            db_path,
            Path(f"{db_path}-wal"),
            Path(f"{db_path}-shm"),
        ):
            candidate.unlink(missing_ok=True)


class TestNightShiftWorkflowDefinition:
    def test_class_is_workflow_defn(self):
        from services.temporal.night_shift_workflow import NightShiftWorkflow

        defn = getattr(
            NightShiftWorkflow, "__temporal_workflow_definition", None
        )
        assert defn is not None, "NightShiftWorkflow missing @workflow.defn"
        assert defn.name == "NightShiftWorkflow"

    def test_class_is_sandboxed_false(self):
        from services.temporal.night_shift_workflow import NightShiftWorkflow

        defn = getattr(NightShiftWorkflow, "__temporal_workflow_definition")
        assert defn.sandboxed is False


class TestNightShiftActivities:
    def test_activities_registered_under_stable_names(self):
        from services.temporal.night_shift_activities import (
            collect_night_shift_activities,
            night_shift_execute,
            night_shift_prepare,
            night_shift_seal_receipt,
        )

        activities = collect_night_shift_activities()
        names = sorted(
            getattr(a, "__temporal_activity_definition").name
            for a in activities
        )
        assert names == [
            "night_shift.execute",
            "night_shift.prepare",
            "night_shift.seal_receipt",
        ]
        assert night_shift_prepare in activities
        assert night_shift_execute in activities
        assert night_shift_seal_receipt in activities

    def test_execution_retry_is_single_attempt(self):
        from services.temporal.night_shift_activities import (
            NIGHT_SHIFT_EXECUTION_RETRY,
        )

        assert NIGHT_SHIFT_EXECUTION_RETRY.maximum_attempts == 1

    def test_execution_activity_is_not_default_retry(self):
        """The execution-causing activity must never use DEFAULT_ACTIVITY_RETRY."""
        from services.temporal.night_shift_activities import (
            NIGHT_SHIFT_EXECUTION_RETRY,
        )
        from services.temporal._retry_policies import DEFAULT_ACTIVITY_RETRY

        assert NIGHT_SHIFT_EXECUTION_RETRY is not DEFAULT_ACTIVITY_RETRY
        assert DEFAULT_ACTIVITY_RETRY.maximum_attempts == 3
        assert NIGHT_SHIFT_EXECUTION_RETRY.maximum_attempts == 1


class TestWorkerRegistration:
    def test_framework_workflows_include_night_shift(self):
        from services.temporal import worker as worker_module

        names = [cls.__name__ for cls in worker_module._framework_workflows()]
        assert "NightShiftWorkflow" in names
        assert "MachinaWorkflow" in names
        assert "AgentWorkflow" in names

    def test_framework_workflow_list_is_unique(self):
        from services.temporal import worker as worker_module

        names = [cls.__name__ for cls in worker_module._framework_workflows()]
        assert len(names) == len(set(names))

    def test_source_goes_through_framework_workflows_helper(self):
        import inspect

        from services.temporal import worker as worker_module

        source = inspect.getsource(worker_module)
        assert source.count("workflows=_framework_workflows()") == 3
        assert "workflows=[" not in source

    def test_night_shift_activities_are_imported_in_worker(self):
        import inspect

        from services.temporal import worker as worker_module

        source = inspect.getsource(worker_module)
        assert "collect_night_shift_activities" in source
        assert "*night_shift_activities" in source
        assert "*registered_night_shift_activities" in source


class TestWorkflowScheduling:
    @pytest.mark.asyncio
    async def test_run_schedules_execute_with_single_attempt_policy(
        self, monkeypatch
    ):
        """The execute activity must be scheduled with the 1-attempt policy."""
        import services.temporal.night_shift_workflow as wf_module
        from services.temporal.night_shift_workflow import NightShiftWorkflow
        from services.temporal.night_shift_activities import (
            NIGHT_SHIFT_EXECUTION_RETRY,
        )

        calls: list[dict] = []

        async def fake_execute_activity(name, *args, **kwargs):
            calls.append({"name": name, "kwargs": kwargs})
            if name == "night_shift.prepare":
                return {
                    "execution_id": "exec-1",
                    "task_id": "a" * 64,
                    "grant_id": "sha256:" + "b" * 64,
                    "adapter_state": "PREPARED",
                }
            return {
                "receipt_digest": "sha256:" + "c" * 64,
                "execution_status": "EXECUTION_COMPLETED",
                "adapter_state": "RECEIPT_SEALED",
            }

        monkeypatch.setattr(
            wf_module.workflow,
            "execute_activity",
            fake_execute_activity,
        )
        monkeypatch.setattr(
            wf_module.workflow,
            "logger",
            MagicMock(),
        )

        wf = NightShiftWorkflow()
        result = await wf.run(
            {
                "grant_bytes": "{}",
                "external_work_unit_ref": "repo://example",
                "external_work_unit_revision": "rev-1",
                "worktree": "/tmp",
                "agent": "general",
                "message": "hi",
                "budget_seconds": 5,
            }
        )
        assert result["success"] is True
        assert result["execution_id"] == "exec-1"
        prepare_call = next(c for c in calls if c["name"] == "night_shift.prepare")
        execute_call = next(c for c in calls if c["name"] == "night_shift.execute")
        assert (
            prepare_call["kwargs"]["retry_policy"] is NIGHT_SHIFT_EXECUTION_RETRY
        )
        assert (
            execute_call["kwargs"]["retry_policy"] is NIGHT_SHIFT_EXECUTION_RETRY
        )
        assert execute_call["kwargs"]["retry_policy"].maximum_attempts == 1

    @pytest.mark.asyncio
    async def test_unbound_consume_failure_reports_sealed_receipt_state(
        self, monkeypatch
    ):
        """The workflow result must report the state sealed by the activity."""
        import services.temporal.night_shift_workflow as wf_module
        from temporalio.exceptions import ApplicationError

        from services.temporal.night_shift_workflow import NightShiftWorkflow

        async def fake_execute_activity(name, *args, **kwargs):
            if name == "night_shift.prepare":
                return {
                    "execution_id": "exec-1",
                    "task_id": "a" * 64,
                    "grant_id": "sha256:" + "b" * 64,
                    "adapter_state": "PREPARED",
                }
            raise ApplicationError(
                "OBO_CONSUMPTION_PORT_UNBOUND: exec-1",
                {
                    "adapter_state": "RECEIPT_SEALED",
                    "execution_status": "FAILED_INFRASTRUCTURE",
                    "receipt_digest": "sha256:" + "c" * 64,
                    "authority_violation_detected": False,
                },
                type="NightShiftContractError",
                non_retryable=True,
            )

        monkeypatch.setattr(
            wf_module.workflow, "execute_activity", fake_execute_activity
        )
        monkeypatch.setattr(wf_module.workflow, "logger", MagicMock())

        result = await NightShiftWorkflow().run(
            {
                "grant_bytes": "{}",
                "external_work_unit_ref": "repo://example",
                "external_work_unit_revision": "rev-1",
                "worktree": "/tmp",
                "agent": "general",
                "message": "hi",
                "budget_seconds": 5,
            }
        )

        assert result["success"] is False
        assert "OBO_CONSUMPTION_PORT_UNBOUND" in result["error"]
        assert result["adapter_state"] == "RECEIPT_SEALED"
        assert result["execution_status"] == "FAILED_INFRASTRUCTURE"
        assert result["receipt_digest"] == "sha256:" + "c" * 64
        assert result["authority_violation_detected"] is False
        assert not {
            "OBO_ACCEPTED",
            "CANDIDATE_READY",
            "HUMAN_ACCEPTED",
        }.intersection(result.values())


class TestExecutePayloadHasNoCallableOBOPort:
    @pytest.mark.asyncio
    async def test_serialized_execute_payload_contains_no_obo_port(
        self, monkeypatch
    ):
        """Temporal's serialized execute payload never carries a callable
        OBO consumption (or terminal) port."""
        import services.temporal.night_shift_workflow as wf_module
        from services.temporal.night_shift_workflow import NightShiftWorkflow

        calls: list[dict] = []

        async def fake_execute_activity(name, *args, **kwargs):
            calls.append({"name": name, "kwargs": kwargs})
            if name == "night_shift.prepare":
                return {
                    "execution_id": "exec-1",
                    "task_id": "a" * 64,
                    "grant_id": "sha256:" + "b" * 64,
                    "adapter_state": "PREPARED",
                }
            return {
                "receipt_digest": "sha256:" + "c" * 64,
                "execution_status": "EXECUTION_COMPLETED",
                "adapter_state": "RECEIPT_SEALED",
            }

        monkeypatch.setattr(
            wf_module.workflow,
            "execute_activity",
            fake_execute_activity,
        )
        monkeypatch.setattr(wf_module.workflow, "logger", MagicMock())

        wf = NightShiftWorkflow()
        await wf.run(
            {
                "grant_bytes": "{}",
                "external_work_unit_ref": "repo://example",
                "external_work_unit_revision": "rev-1",
                "worktree": "/tmp",
                "agent": "general",
                "message": "hi",
                "budget_seconds": 5,
            }
        )
        execute_call = next(
            c for c in calls if c["name"] == "night_shift.execute"
        )
        payload = execute_call["kwargs"]["args"][0]
        assert "consume_grant" not in payload
        assert "record_terminal" not in payload
        for key, value in payload.items():
            assert not callable(value), (
                f"callable OBO port leaked into serialized payload: {key}"
            )


class TestExecuteActivityFailClosedWithoutOBOPort:
    async def test_prepare_rejects_pilot_before_and_after_reservation(
        self, night_database, monkeypatch
    ):
        from temporalio.exceptions import ApplicationError
        from temporalio.testing import ActivityEnvironment
        from services.night_shift.reservation_migration import (
            PILOT_ID, PILOT_REVISION, PILOT_TASK_ID, PILOT_WORK_UNIT_REF,
        )
        from services.temporal.night_shift_activities import night_shift_prepare

        store = NightShiftStore(night_database)

        async def fake_store():
            return store

        monkeypatch.setattr("services.temporal.night_shift_activities._store", fake_store)
        grant = _grant_dict()
        grant.update({
            "task_id": PILOT_TASK_ID,
            "external_work_unit_ref": PILOT_WORK_UNIT_REF,
            "external_work_unit_revision": PILOT_REVISION,
        })
        payload = {
            "grant_bytes": canonical_json_bytes(grant).decode(),
            "external_work_unit_ref": PILOT_WORK_UNIT_REF,
            "external_work_unit_revision": PILOT_REVISION,
        }
        env = ActivityEnvironment()
        with pytest.raises(ApplicationError, match="PILOT_RESERVATION_REQUIRED"):
            await env.run(night_shift_prepare, payload)
        reserved = await store.reserve_execution(
            request_key="prepare-bypass-intent", task_id=PILOT_TASK_ID,
            external_work_unit_ref=PILOT_WORK_UNIT_REF,
            external_work_unit_revision=PILOT_REVISION, executor_class="OPENCOMPANY",
            worker_class="OPENCODE", pilot_id=PILOT_ID, ttl_seconds=60,
        )
        with pytest.raises(ApplicationError, match="PILOT_RESERVATION_REQUIRED"):
            await env.run(night_shift_prepare, payload)
        assert await store.get_execution(reserved["execution_id"]) is None

    async def test_execute_activity_fails_closed_with_unbound_port(
        self, night_database, monkeypatch
    ):
        """The registered Temporal path is safely non-executable: a
        smuggled payload pseudo-port is never invoked, the adapter fails
        closed with OBO_CONSUMPTION_PORT_UNBOUND before claim/spawn, and
        the attempt is surfaced as a non-retryable ApplicationError."""
        from temporalio.exceptions import ApplicationError
        from temporalio.testing import ActivityEnvironment

        from services.night_shift.adapter import NightShiftAdapter
        from services.temporal.night_shift_activities import (
            night_shift_execute,
        )

        store = NightShiftStore(night_database)
        row = await NightShiftAdapter(store).admit(
            grant_bytes=_grant_bytes(),
            external_work_unit_ref="repo://example",
            external_work_unit_revision="rev-1",
        )

        spawn = {"called": False}

        async def fake_run_opencode(**kwargs):
            spawn["called"] = True
            raise AssertionError("must not spawn without OBO consumption")

        monkeypatch.setattr(
            "services.night_shift.adapter.run_opencode",
            fake_run_opencode,
        )

        async def fake_store():
            return store

        monkeypatch.setattr(
            "services.temporal.night_shift_activities._store",
            fake_store,
        )

        payload = {
            "execution_id": row["execution_id"],
            "grant_bytes": _grant_bytes().decode("utf-8"),
            "external_work_unit_ref": "repo://example",
            "external_work_unit_revision": "rev-1",
            "budget_seconds": 5,
            "worktree": "/tmp",
            "agent": "general",
            "message": "hi",
            # Smuggled pseudo-ports: a JSON-serialized payload must never
            # be treated as a callable OBO consumption port.
            "consume_grant": "NOT-A-CALLABLE",
            "record_terminal": "NOT-A-CALLABLE",
        }
        env = ActivityEnvironment()
        with pytest.raises(ApplicationError) as excinfo:
            await env.run(night_shift_execute, payload)
        assert excinfo.value.non_retryable is True
        assert "OBO_CONSUMPTION_PORT_UNBOUND" in str(excinfo.value)
        assert spawn["called"] is False

        final = await store.get_execution(row["execution_id"])
        assert final is not None
        assert final["adapter_state"] == "RECEIPT_SEALED"
        assert final["worker_claimed"] is False
        assert final["consumption_attempted"] is False
        receipt = await store.get_receipt(row["execution_id"])
        assert receipt is not None
        assert (
            receipt["receipt"]["execution_status"] == "FAILED_INFRASTRUCTURE"
        )
        assert receipt["receipt"]["authority_violation_detected"] is False
        assert excinfo.value.details[0] == {
            "adapter_state": final["adapter_state"],
            "execution_status": receipt["receipt"]["execution_status"],
            "receipt_digest": receipt["receipt_digest"],
            "authority_violation_detected": receipt["receipt"][
                "authority_violation_detected"
            ],
        }
        forbidden_acceptance_states = {
            "OBO_ACCEPTED",
            "CANDIDATE_READY",
            "HUMAN_ACCEPTED",
        }
        assert forbidden_acceptance_states.isdisjoint(
            receipt["receipt"].keys()
        )
        scalar_receipt_values = {
            value
            for value in receipt["receipt"].values()
            if isinstance(value, str)
        }
        assert forbidden_acceptance_states.isdisjoint(
            scalar_receipt_values
        )

    def test_execute_activity_never_reads_ports_from_payload(self):
        import inspect

        from services.temporal.night_shift_activities import (
            night_shift_execute,
        )

        source = inspect.getsource(night_shift_execute)
        for pattern in (
            'payload.get("consume_grant")',
            'payload["consume_grant"]',
            'payload.get("record_terminal")',
            'payload["record_terminal"]',
        ):
            assert pattern not in source, (
                f"activity must not read {pattern} from serialized payload"
            )
