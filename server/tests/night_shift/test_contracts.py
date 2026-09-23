"""Frozen OBO Night Shift contract constants and canonicalization."""

from __future__ import annotations

import pytest

from services.night_shift.contracts import (
    ADAPTER_STATES,
    EXECUTION_COMPLETED,
    EXECUTION_STATUSES,
    FAILED_INFRASTRUCTURE,
    CANCELLED,
    BUDGET_EXHAUSTED,
    OPENCODE_BINARY_PATH,
    OPENCODE_SHA256,
    OPENCODE_VERSION,
    NightShiftContractError,
    canonical_json_bytes,
    canonical_receipt_bytes,
    evidence_ref,
    grant_id_from_bytes,
    receipt_digest,
    sort_evidence_refs,
    validate_grant,
    validate_grant_bytes,
    validate_receipt,
)


def _valid_grant() -> dict:
    return {
        "format": "obo-execution-grant-v1",
        "task_kind": "REPOSITORY_CODE_TASK",
        "task_id": "a" * 64,
        "external_work_unit_ref": "repo://example/work-unit",
        "external_work_unit_revision": "rev-1",
        "executor_class": "OPENCOMPANY",
        "execution_id": "exec-1",
        "fresh_admission_required": True,
        "single_use": True,
        "replayable_after_terminal_state": False,
    }


def test_adapter_states_are_frozen_set():
    assert ADAPTER_STATES == frozenset(
        {
            "RECEIVED",
            "PREPARED",
            "CONSUMPTION_CONFIRMED",
            "WORKER_RUNNING",
            "TERMINAL",
            "RECEIPT_SEALED",
        }
    )


def test_execution_statuses_match_frozen_contract():
    assert EXECUTION_STATUSES == frozenset(
        {
            EXECUTION_COMPLETED,
            FAILED_INFRASTRUCTURE,
            CANCELLED,
            BUDGET_EXHAUSTED,
        }
    )


def test_opencode_identity_constants():
    assert OPENCODE_BINARY_PATH == "/home/miko/.opencode/bin/opencode"
    assert OPENCODE_VERSION == "1.18.32"
    assert OPENCODE_SHA256 == (
        "513f500a1a5ea1dc7d865547ac87b32a8936334e8d5abd5b3ff585c45a170080"
    )


def test_canonical_json_is_sorted_indent2_ascii_trailing_newline():
    data = canonical_json_bytes({"b": 1, "a": 2})
    assert data.endswith(b"\n")
    assert b'"a"' < b'"b"'
    assert data == b'{\n  "a": 2,\n  "b": 1\n}\n'


def test_grant_accepts_valid_dict():
    grant = validate_grant(_valid_grant())
    assert grant["executor_class"] == "OPENCOMPANY"


def test_grant_rejects_unknown_field():
    raw = _valid_grant()
    raw["extra"] = 1
    with pytest.raises(NightShiftContractError, match="GRANT_SCHEMA_UNKNOWN_FIELD"):
        validate_grant(raw)


def test_grant_rejects_wrong_executor_class():
    raw = _valid_grant()
    raw["executor_class"] = "SOMETHING_ELSE"
    with pytest.raises(NightShiftContractError, match="EXECUTOR_CLASS_MISMATCH"):
        validate_grant(raw)


def test_grant_rejects_wrong_task_kind():
    raw = _valid_grant()
    raw["task_kind"] = "WRONG"
    with pytest.raises(NightShiftContractError, match="TASK_KIND_MISMATCH"):
        validate_grant(raw)


def test_grant_rejects_bad_execution_id():
    raw = _valid_grant()
    raw["execution_id"] = "bad id with spaces"
    with pytest.raises(NightShiftContractError, match="EXECUTION_ID_MISMATCH"):
        validate_grant(raw)


def test_grant_rejects_bad_task_id():
    raw = _valid_grant()
    raw["task_id"] = "not-a-sha"
    with pytest.raises(NightShiftContractError, match="TASK_ID_MISMATCH"):
        validate_grant(raw)


def test_grant_bytes_noncanonical_fails_closed():
    # Non-canonical: not sorted/indented the frozen way.
    raw = b'{"format":"obo-execution-grant-v1"}'
    with pytest.raises(NightShiftContractError, match="GRANT_NONCANONICAL_BYTES"):
        validate_grant_bytes(raw)


def test_grant_id_is_tagged_sha256_of_canonical_bytes():
    data = canonical_json_bytes(_valid_grant())
    gid = grant_id_from_bytes(data)
    assert gid.startswith("sha256:")
    assert len(gid) == len("sha256:") + 64


def _completed_receipt() -> dict:
    grant = _valid_grant()
    refs = sort_evidence_refs(
        [
            evidence_ref(
                "EXECUTOR_RESULT",
                "opencompany://night-shift/exec-1/result",
                {"ok": True},
            ),
            evidence_ref(
                "OBO_NATIVE_EXECUTION_EVIDENCE",
                "opencompany://night-shift/exec-1/native",
                {"task_id": grant["task_id"]},
            ),
        ]
    )
    return {
        "format": "obo-execution-receipt-v1",
        "task_id": grant["task_id"],
        "grant_id": "sha256:" + "b" * 64,
        "external_work_unit_ref": grant["external_work_unit_ref"],
        "external_work_unit_revision": grant["external_work_unit_revision"],
        "executor_class": "OPENCOMPANY",
        "execution_id": grant["execution_id"],
        "execution_status": EXECUTION_COMPLETED,
        "attempt_count": 1,
        "result_digest": "sha256:" + "c" * 64,
        "evidence_refs": refs,
        "authority_violation_detected": False,
    }


def test_receipt_accepts_valid_completed():
    receipt = validate_receipt(_completed_receipt())
    assert receipt["execution_status"] == EXECUTION_COMPLETED


def test_receipt_rejects_unknown_field():
    raw = _completed_receipt()
    raw["nope"] = 1
    with pytest.raises(NightShiftContractError, match="RECEIPT_SCHEMA_UNKNOWN_FIELD"):
        validate_receipt(raw)


def test_receipt_rejects_non_terminal_status():
    raw = _completed_receipt()
    raw["execution_status"] = "OBO_ACCEPTED"
    with pytest.raises(NightShiftContractError, match="RECEIPT_SCHEMA_INVALID"):
        validate_receipt(raw)


def test_receipt_requires_evidence_for_completed():
    raw = _completed_receipt()
    raw["evidence_refs"] = [
        evidence_ref(
            "EXECUTOR_RESULT",
            "opencompany://night-shift/exec-1/result",
            {"ok": True},
        )
    ]
    with pytest.raises(
        NightShiftContractError, match="RECEIPT_REQUIRED_EVIDENCE_MISSING"
    ):
        validate_receipt(raw)


def test_receipt_digest_is_stable_over_canonical_bytes():
    receipt = _completed_receipt()
    assert receipt_digest(receipt) == receipt_digest(dict(receipt))


def test_canonical_receipt_bytes_roundtrip():
    receipt = _completed_receipt()
    data = canonical_receipt_bytes(receipt)
    assert data.endswith(b"\n")


def test_evidence_ref_digest_is_tagged_sha256():
    ref = evidence_ref(
        "EXECUTOR_RESULT",
        "opencompany://night-shift/x/result",
        {"a": 1},
    )
    assert ref["digest"].startswith("sha256:")
    assert set(ref) == {"evidence_type", "ref", "digest"}


def test_completed_receipt_rejects_completion_as_acceptance():
    # OpenCompany completion is never OBO acceptance — only the four
    # execution statuses are representable.
    raw = _completed_receipt()
    for forbidden in (
        "OBO_ACCEPTED",
        "ACCEPTED",
        "CANDIDATE_READY",
        "HUMAN_REVIEW_REQUIRED",
        "BLOCKED",
    ):
        raw["execution_status"] = forbidden
        with pytest.raises(NightShiftContractError):
            validate_receipt(raw)
