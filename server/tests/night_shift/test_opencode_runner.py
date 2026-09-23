"""OpenCode runner: identity gate + canonical argv shape."""

from __future__ import annotations

import pytest

from services.night_shift.contracts import (
    OPENCODE_BINARY_PATH,
    OPENCODE_SHA256,
    OPENCODE_VERSION,
    NightShiftContractError,
)
from services.night_shift.opencode_runner import (
    build_argv,
    digest_of_stdout,
    verify_opencode_identity,
)


def test_build_argv_is_canonical_shape():
    argv = build_argv(
        budget_seconds=30,
        worktree="/tmp/wt",
        agent="general",
        message="do the thing",
    )
    assert argv[0].endswith("timeout")
    assert argv[1] == "30s"
    assert argv[2] == OPENCODE_BINARY_PATH
    assert argv[3:7] == ["run", "--format", "json", "--pure"]
    assert "--dir" in argv and "/tmp/wt" in argv
    assert "--agent" in argv and "general" in argv
    assert argv[-1] == "do the thing"
    assert "--auto" not in argv


def test_build_argv_includes_model_when_present():
    argv = build_argv(
        budget_seconds=10,
        worktree="/tmp/wt",
        agent="plan",
        message="hi",
        model="opencode/mimo-v2.5-free",
    )
    assert "-m" in argv
    assert "opencode/mimo-v2.5-free" in argv


def test_build_argv_rejects_zero_budget():
    with pytest.raises(NightShiftContractError, match="INVALID_BUDGET"):
        build_argv(
            budget_seconds=0,
            worktree="/tmp/wt",
            agent="general",
            message="hi",
        )


def test_build_argv_rejects_empty_message():
    with pytest.raises(NightShiftContractError, match="EMPTY_MESSAGE"):
        build_argv(
            budget_seconds=10,
            worktree="/tmp/wt",
            agent="general",
            message="   ",
        )


def test_verify_opencode_identity_passes_on_frozen_binary():
    digest = verify_opencode_identity()
    assert digest == OPENCODE_SHA256


def test_opencode_constants_unchanged():
    assert OPENCODE_BINARY_PATH == "/home/miko/.opencode/bin/opencode"
    assert OPENCODE_VERSION == "1.18.32"
    assert OPENCODE_SHA256 == (
        "513f500a1a5ea1dc7d865547ac87b32a8936334e8d5abd5b3ff585c45a170080"
    )


def test_digest_of_stdout_is_tagged():
    d = digest_of_stdout("{}")
    assert d.startswith("sha256:")
    assert len(d) == len("sha256:") + 64


def test_digest_of_stdout_is_stable():
    assert digest_of_stdout("abc") == digest_of_stdout("abc")
    assert digest_of_stdout("abc") != digest_of_stdout("abd")
