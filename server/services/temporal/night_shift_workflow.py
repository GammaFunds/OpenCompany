"""Night Shift Temporal workflow: prepare → execute (single attempt) → seal.

Registered on the framework worker via ``_framework_workflows()``. The
execution activity is scheduled with a one-attempt RetryPolicy so a
post-consumption OpenCode spawn is never re-dispatched by Temporal.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any, Dict

from temporalio import workflow
from temporalio.workflow import ActivityCancellationType

with workflow.unsafe.imports_passed_through():
    from services.temporal.night_shift_activities import (
        NIGHT_SHIFT_EXECUTION_RETRY,
    )


@workflow.defn(name="NightShiftWorkflow", sandboxed=False)
class NightShiftWorkflow:
    """Drive one Night Shift execution to a sealed receipt."""

    def __init__(self) -> None:
        self._control_paused = False

    @workflow.signal
    async def pause(self) -> None:
        self._control_paused = True

    @workflow.signal
    async def resume(self) -> None:
        self._control_paused = False

    async def _wait_until_resumed(self) -> None:
        if self._control_paused:
            await workflow.wait_condition(lambda: not self._control_paused)

    @workflow.run
    async def run(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """``context`` shape::

            {
                "grant_bytes": str | bytes,
                "external_work_unit_ref": str,
                "external_work_unit_revision": str,
                "worktree": str,
                "agent": str,
                "message": str,
                "budget_seconds": int,
                "model": Optional[str],
            }
        """
        cancellation = {
            "cancellation_type": ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
        }

        await self._wait_until_resumed()
        prepared = await workflow.execute_activity(
            "night_shift.prepare",
            args=[{
                "grant_bytes": context["grant_bytes"],
                "external_work_unit_ref": context[
                    "external_work_unit_ref"
                ],
                "external_work_unit_revision": context[
                    "external_work_unit_revision"
                ],
            }],
            activity_id="night-shift-prepare",
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=NIGHT_SHIFT_EXECUTION_RETRY,
            **cancellation,
        )

        await self._wait_until_resumed()
        execute_payload = {
            **context,
            "execution_id": prepared["execution_id"],
            "grant_bytes": context["grant_bytes"],
        }
        # Single attempt: NIGHT_SHIFT_EXECUTION_RETRY has
        # maximum_attempts=1. A post-consumption failure is terminal.
        try:
            sealed = await workflow.execute_activity(
                "night_shift.execute",
                args=[execute_payload],
                activity_id=f"night-shift-execute-{prepared['execution_id']}",
                start_to_close_timeout=timedelta(
                    seconds=int(
                        context.get("budget_seconds") or 300
                    )
                    + 60
                ),
                retry_policy=NIGHT_SHIFT_EXECUTION_RETRY,
                **cancellation,
            )
        except asyncio.CancelledError:
            workflow.logger.error(
                "NightShiftWorkflow cancelled after consumption; "
                "no relaunch, no resume"
            )
            raise
        except Exception as exc:  # noqa: BLE001 — terminal, never retried
            workflow.logger.error(
                f"NightShiftWorkflow execution failed terminally: {exc}"
            )
            result = {
                "success": False,
                "execution_id": prepared["execution_id"],
                "grant_id": prepared["grant_id"],
                "error": str(exc),
                "adapter_state": "TERMINAL",
            }
            details = getattr(exc, "details", ())
            receipt_state = (
                details[0]
                if details and isinstance(details[0], dict)
                else {}
            )
            if receipt_state.get("adapter_state") == "RECEIPT_SEALED":
                result.update(
                    {
                        "adapter_state": receipt_state["adapter_state"],
                        "execution_status": receipt_state["execution_status"],
                        "receipt_digest": receipt_state["receipt_digest"],
                        "authority_violation_detected": receipt_state[
                            "authority_violation_detected"
                        ],
                    }
                )
            return result

        return {
            "success": True,
            "execution_id": prepared["execution_id"],
            "grant_id": prepared["grant_id"],
            "receipt_digest": sealed.get("receipt_digest"),
            "execution_status": sealed.get("execution_status"),
            "adapter_state": sealed.get("adapter_state"),
        }


__all__ = ["NightShiftWorkflow"]
