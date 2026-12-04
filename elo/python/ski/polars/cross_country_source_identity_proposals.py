"""Unwired, exact source-identity proposals; confers no runtime permission.

Accept bytes, never paths. This module does not load histories, ledgers, prices,
models, source URLs, or authority-selected code. A future reviewed adapter and
adoption record are required before any proposal can affect a roster.
"""
from __future__ import annotations

import copy
import hashlib
import json
from typing import Any

PROPOSALS_SHA256 = "66d6df0e28f963710bdd7e45ac51c229fa2a3113cda6ae43efebe08f3c68f471"
MAX_BYTES = 128 * 1024
REQUEST_FIELDS = frozenset({
    "logical_date", "venue", "source_status_id", "source_url", "raw_literal",
    "published_at", "source_status_object_sha256", "country_context_literal",
    "sex", "nation", "source_namespace", "fis_competitor_id", "fis_code",
})


class SourceIdentityProposalError(ValueError):
    """The supplied request is outside this closed, reviewed proposal."""


def _pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise SourceIdentityProposalError("duplicate JSON key")
        result[key] = value
    return result


def _reject_constant(value: str) -> None:
    raise SourceIdentityProposalError(f"nonfinite JSON constant: {value}")


def load_proposals(raw: bytes) -> dict[str, Any]:
    """Verify the exact source-controlled proposal snapshot, without adoption."""
    if type(raw) is not bytes or not 0 < len(raw) <= MAX_BYTES:
        raise SourceIdentityProposalError("expected bounded immutable bytes")
    if hashlib.sha256(raw).hexdigest() != PROPOSALS_SHA256:
        raise SourceIdentityProposalError("proposal bytes differ from reviewed source")
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs,
                           parse_constant=_reject_constant)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SourceIdentityProposalError("invalid proposal JSON") from exc
    if (value["schema_version"] != "nordicnumbers.xc-source-identity-proposals/v1"
            or value["runtime_enabled"] is not False or len(value["entries"]) != 6):
        raise SourceIdentityProposalError("unsupported proposal version or capability")
    return value


def request_for_entry(entry: dict[str, Any]) -> dict[str, str]:
    """Expose the exact selector, preserving raw spelling and source scope."""
    source, scope, identity = entry["source"], entry["scope"], entry["identity"]
    return {
        "logical_date": scope["logical_date"], "venue": scope["venue"],
        "source_status_id": source["status_id"], "source_url": source["url"],
        "raw_literal": source["raw_literal"], "published_at": source["published_at"],
        "source_status_object_sha256": source["raw_status_ref"]["object_sha256"],
        "country_context_literal": source["country_context_literal"],
        **{key: identity[key] for key in (
            "nation", "source_namespace", "fis_competitor_id", "fis_code")},
        "sex": scope["sex"],
    }


def propose_identity(raw: bytes, request: dict[str, str]) -> dict[str, Any]:
    """Return proposal DATA only for one exact source/person tuple.

    Neither this result nor the review record is a runtime import, price join,
    participation mask, history-membership assertion, or feature permission.
    """
    if (type(request) is not dict or set(request) != REQUEST_FIELDS
            or any(type(value) is not str or not value for value in request.values())):
        raise SourceIdentityProposalError("closed request requires exact string fields")
    entries = load_proposals(raw)["entries"]
    matches = [entry for entry in entries if request_for_entry(entry) == request]
    if len(matches) != 1:
        raise SourceIdentityProposalError("no unique exact source-scoped proposal")
    entry = matches[0]
    return copy.deepcopy({
        "schema_version": "nordicnumbers.xc-source-identity-proposal-result/v1",
        "phase": "source_identity_proposal", "runtime_adopted": False,
        "identity": entry["identity"], "source": entry["source"],
        "scope": entry["scope"], "review": entry["review"],
        "permissions": {name: False for name in (
            "runtime_import", "history_enrollment", "historical_id_merge",
            "prior_initialization", "prediction_ledger_join", "price_join",
            "participation_mask", "feature_preparation", "forecast_publication")},
        "readiness": {name: None for name in (
            "primary_history", "prediction_ledger", "features", "history_0_8")},
    })
