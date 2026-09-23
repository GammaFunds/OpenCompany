"""Frozen OBO Night Shift Execution Handoff constants and helpers."""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any

GRANT_FORMAT = "obo-execution-grant-v1"
RECEIPT_FORMAT = "obo-execution-receipt-v1"
TASK_KIND = "REPOSITORY_CODE_TASK"
EXECUTOR_CLASS = "OPENCOMPANY"
GRANT_STATE_FORMAT = "obo-execution-grant-state-v1"

SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
TAGGED_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")

GRANT_FIELDS = frozenset(
    {
        "format",
        "task_kind",
        "task_id",
        "external_work_unit_ref",
        "external_work_unit_revision",
        "executor_class",
        "execution_id",
        "fresh_admission_required",
        "single_use",
        "replayable_after_terminal_state",
    }
)
RECEIPT_FIELDS = frozenset(
    {
        "format",
        "task_id",
        "grant_id",
        "external_work_unit_ref",
        "external_work_unit_revision",
        "executor_class",
        "execution_id",
        "execution_status",
        "attempt_count",
        "result_digest",
        "evidence_refs",
        "authority_violation_detected",
    }
)
EVIDENCE_FIELDS = frozenset({"evidence_type", "ref", "digest"})
EVIDENCE_TYPES = frozenset(
    {
        "OBO_NATIVE_EXECUTION_EVIDENCE",
        "EXECUTOR_RESULT",
        "EXECUTOR_INFRASTRUCTURE",
        "EXECUTOR_CANCELLATION",
        "EXECUTOR_BUDGET",
    }
)

EXECUTION_COMPLETED = "EXECUTION_COMPLETED"
FAILED_INFRASTRUCTURE = "FAILED_INFRASTRUCTURE"
CANCELLED = "CANCELLED"
BUDGET_EXHAUSTED = "BUDGET_EXHAUSTED"
EXECUTION_STATUSES = frozenset(
    {EXECUTION_COMPLETED, FAILED_INFRASTRUCTURE, CANCELLED, BUDGET_EXHAUSTED}
)

# OpenCompany adapter execution states (not OBO grant lifecycle).
ADAPTER_STATES = frozenset(
    {
        "RECEIVED",
        "PREPARED",
        "CONSUMPTION_CONFIRMED",
        "WORKER_RUNNING",
        "TERMINAL",
        "RECEIPT_SEALED",
    }
)

# Frozen OpenCode runner identity. Drift = STOP before first execution.
OPENCODE_BINARY_PATH = "/home/miko/.opencode/bin/opencode"
OPENCODE_VERSION = "1.18.32"
OPENCODE_SHA256 = "513f500a1a5ea1dc7d865547ac87b32a8936334e8d5abd5b3ff585c45a170080"

MAX_ACTIVE_NIGHT_TASKS = 1


class NightShiftContractError(ValueError):
    """User-correctable contract violation (NodeUserError-equivalent)."""


def canonical_json_bytes(value: Any) -> bytes:
    """Frozen OBO canonical JSON: sorted, indent=2, ASCII, trailing newline."""
    try:
        return (
            json.dumps(
                value,
                sort_keys=True,
                indent=2,
                ensure_ascii=True,
                allow_nan=False,
            )
            + "\n"
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise NightShiftContractError(f"NONCANONICAL_VALUE: {exc}") from exc


def validate_grant(raw: Any) -> dict[str, Any]:
    """Validate a normalized obo-execution-grant-v1 dict."""
    if not isinstance(raw, dict):
        raise NightShiftContractError("GRANT_SCHEMA_INVALID")
    extra = set(raw) - GRANT_FIELDS
    missing = GRANT_FIELDS - set(raw)
    if extra:
        raise NightShiftContractError("GRANT_SCHEMA_UNKNOWN_FIELD")
    if missing:
        raise NightShiftContractError("GRANT_SCHEMA_MISSING_FIELD")
    if raw["format"] != GRANT_FORMAT:
        raise NightShiftContractError("GRANT_SCHEMA_INVALID")
    if raw["task_kind"] != TASK_KIND:
        raise NightShiftContractError("TASK_KIND_MISMATCH")
    if raw["executor_class"] != EXECUTOR_CLASS:
        raise NightShiftContractError("EXECUTOR_CLASS_MISMATCH")
    if (
        raw["fresh_admission_required"] is not True
        or raw["single_use"] is not True
        or raw["replayable_after_terminal_state"] is not False
    ):
        raise NightShiftContractError("GRANT_SCHEMA_INVALID")
    if not isinstance(raw["execution_id"], str) or not TOKEN_RE.fullmatch(
        raw["execution_id"]
    ):
        raise NightShiftContractError("EXECUTION_ID_MISMATCH")
    if not isinstance(raw["task_id"], str) or not SHA256_RE.fullmatch(raw["task_id"]):
        raise NightShiftContractError("TASK_ID_MISMATCH")
    return dict(raw)


def validate_grant_bytes(data: bytes) -> dict[str, Any]:
    """Parse and validate canonical grant bytes."""
    try:
        value = json.loads(bytes(data).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise NightShiftContractError("GRANT_NONCANONICAL_BYTES") from exc
    if canonical_json_bytes(value) != bytes(data):
        raise NightShiftContractError("GRANT_NONCANONICAL_BYTES")
    return validate_grant(value)


def grant_id_from_bytes(data: bytes) -> str:
    validate_grant_bytes(data)
    return "sha256:" + hashlib.sha256(bytes(data)).hexdigest()


def validate_receipt(raw: Any) -> dict[str, Any]:
    """Validate a normalized obo-execution-receipt-v1 dict."""
    if not isinstance(raw, dict):
        raise NightShiftContractError("RECEIPT_SCHEMA_INVALID")
    extra = set(raw) - RECEIPT_FIELDS
    missing = RECEIPT_FIELDS - set(raw)
    if extra:
        raise NightShiftContractError("RECEIPT_SCHEMA_UNKNOWN_FIELD")
    if missing:
        raise NightShiftContractError("RECEIPT_SCHEMA_MISSING_FIELD")
    if raw["format"] != RECEIPT_FORMAT:
        raise NightShiftContractError("RECEIPT_SCHEMA_INVALID")
    if raw["executor_class"] != EXECUTOR_CLASS:
        raise NightShiftContractError("EXECUTOR_CLASS_MISMATCH")
    status = raw["execution_status"]
    if status not in EXECUTION_STATUSES:
        raise NightShiftContractError("RECEIPT_SCHEMA_INVALID")
    if not isinstance(raw["execution_id"], str) or not TOKEN_RE.fullmatch(
        raw["execution_id"]
    ):
        raise NightShiftContractError("EXECUTION_ID_MISMATCH")
    attempts = raw["attempt_count"]
    if isinstance(attempts, bool) or not isinstance(attempts, int) or attempts < 1:
        raise NightShiftContractError("RECEIPT_SCHEMA_INVALID")
    result_digest_value = raw["result_digest"]
    if status == EXECUTION_COMPLETED:
        if not isinstance(result_digest_value, str) or not TAGGED_SHA256_RE.fullmatch(
            result_digest_value
        ):
            raise NightShiftContractError("RECEIPT_SCHEMA_INVALID")
    elif result_digest_value is not None and (
        not isinstance(result_digest_value, str)
        or not TAGGED_SHA256_RE.fullmatch(result_digest_value)
    ):
        raise NightShiftContractError("RECEIPT_SCHEMA_INVALID")
    if not isinstance(raw["authority_violation_detected"], bool):
        raise NightShiftContractError("RECEIPT_SCHEMA_INVALID")
    refs = raw["evidence_refs"]
    if not isinstance(refs, list) or not 1 <= len(refs) <= 64:
        raise NightShiftContractError("RECEIPT_REQUIRED_EVIDENCE_MISSING")
    requirements = {
        EXECUTION_COMPLETED: {
            "OBO_NATIVE_EXECUTION_EVIDENCE",
            "EXECUTOR_RESULT",
        },
        BUDGET_EXHAUSTED: {
            "OBO_NATIVE_EXECUTION_EVIDENCE",
            "EXECUTOR_BUDGET",
        },
        FAILED_INFRASTRUCTURE: {"EXECUTOR_INFRASTRUCTURE"},
        CANCELLED: {"EXECUTOR_CANCELLATION"},
    }
    types: set[str] = set()
    for item in refs:
        if not isinstance(item, dict) or set(item) != EVIDENCE_FIELDS:
            raise NightShiftContractError("RECEIPT_SCHEMA_INVALID")
        if item["evidence_type"] not in EVIDENCE_TYPES:
            raise NightShiftContractError("RECEIPT_SCHEMA_INVALID")
        types.add(item["evidence_type"])
    if not requirements[status].issubset(types):
        raise NightShiftContractError("RECEIPT_REQUIRED_EVIDENCE_MISSING")
    if not isinstance(raw["task_id"], str) or not SHA256_RE.fullmatch(raw["task_id"]):
        raise NightShiftContractError("TASK_ID_MISMATCH")
    if (
        not isinstance(raw["grant_id"], str)
        or not TAGGED_SHA256_RE.fullmatch(raw["grant_id"])
    ):
        raise NightShiftContractError("GRANT_ID_MISMATCH")
    return dict(raw)


def canonical_receipt_bytes(receipt: dict[str, Any]) -> bytes:
    validate_receipt(receipt)
    return canonical_json_bytes(receipt)


def receipt_digest(receipt: dict[str, Any]) -> str:
    return "sha256:" + hashlib.sha256(
        canonical_receipt_bytes(receipt)
    ).hexdigest()


def evidence_ref(evidence_type: str, ref: str, payload: Any) -> dict[str, str]:
    """Build one sorted evidence ref with a tagged digest over payload bytes."""
    if evidence_type not in EVIDENCE_TYPES:
        raise NightShiftContractError("RECEIPT_SCHEMA_INVALID")
    digest = "sha256:" + hashlib.sha256(canonical_json_bytes(payload)).hexdigest()
    return {"evidence_type": evidence_type, "ref": ref, "digest": digest}


def sort_evidence_refs(refs: list[dict[str, str]]) -> list[dict[str, str]]:
    return sorted(refs, key=lambda x: (x["evidence_type"], x["ref"], x["digest"]))


__all__ = [
    "ADAPTER_STATES",
    "BUDGET_EXHAUSTED",
    "CANCELLED",
    "EVIDENCE_FIELDS",
    "EVIDENCE_TYPES",
    "EXECUTOR_CLASS",
    "EXECUTION_COMPLETED",
    "EXECUTION_STATUSES",
    "FAILED_INFRASTRUCTURE",
    "GRANT_FIELDS",
    "GRANT_FORMAT",
    "GRANT_STATE_FORMAT",
    "MAX_ACTIVE_NIGHT_TASKS",
    "NightShiftContractError",
    "OPENCODE_BINARY_PATH",
    "OPENCODE_SHA256",
    "OPENCODE_VERSION",
    "RECEIPT_FIELDS",
    "RECEIPT_FORMAT",
    "SHA256_RE",
    "TAGGED_SHA256_RE",
    "TASK_KIND",
    "TOKEN_RE",
    "canonical_json_bytes",
    "canonical_receipt_bytes",
    "evidence_ref",
    "grant_id_from_bytes",
    "receipt_digest",
    "sort_evidence_refs",
    "validate_grant",
    "validate_grant_bytes",
    "validate_receipt",
]
