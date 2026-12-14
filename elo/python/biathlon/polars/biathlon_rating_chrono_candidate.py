#!/usr/bin/env python3
"""Materialize complete Biathlon rating and chrono promotion candidates.

This deliberately large, explicit step is separate from the lightweight hosted
shadow. It replaces a parity-proven historical event or appends finalized new
events in isolated history copies, rebuilds every individual and relay-inclusive
rating stream, verifies the accepted rows remain identical, then feeds the full
outputs into the deterministic chrono generator. Accepted data is never written
and application/publication remain disabled.
"""

from __future__ import annotations

import argparse
import hashlib
import csv
import sys
import numpy as np
import json
import shutil
import tempfile
from pathlib import Path
from typing import Any

import polars as pl

from biathlon_chrono_parity import (
    KEY_COLUMNS,
    _read as read_chrono,
    RATING_COLUMNS,
    SEXES,
    build_chrono,
    compare_chrono,
    preserve_prior_offseason_archives,
)
from biathlon_elevation_parity import add_elevation, compare_elevation
from biathlon_elo_parity import (
    ARTIFACT_NAMES,
    INPUT_PARITY_FIELDS,
    STREAMS,
    _read_csv,
    accepted_output_frame,
    compare_ratings,
    history_frame,
    load_engine,
    splice_candidates,
    stream_input,
)
from biathlon_relay_team_parity import (
    ARTIFACTS as TEAM_ARTIFACTS,
    compare_team_artifact,
    csv_ready,
    load_aggregator,
)
from biathlon_runtime_shadow import fingerprint_tree
from ibu_source_contract import IBUContractError

REPORT_SCHEMA = "nordicnumbers.biathlon-rating-chrono-candidate/v1"
POLICIES = {"individual": False, "relay": True}


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _safe_output(
    output_dir: Path,
    candidate_dir: Path,
    individual_dir: Path,
    relay_dir: Path,
) -> Path:
    output_dir = output_dir.expanduser().resolve()
    if output_dir.exists():
        raise IBUContractError(f"rating/chrono candidate output exists: {output_dir}")
    for protected in (
        candidate_dir.resolve(),
        individual_dir.resolve(),
        relay_dir.resolve(),
    ):
        if output_dir == protected or protected in output_dir.parents:
            raise IBUContractError(
                "rating/chrono candidate output must be outside source and accepted data"
            )
    return output_dir


def _candidate_receipt(path: Path, rows: int, staging: Path) -> dict[str, Any]:
    return {
        "file": path.relative_to(staging).as_posix(),
        "rows": rows,
        "bytes": path.stat().st_size,
        "sha256": _sha256(path),
    }


def _policy_candidate_dir(candidate_dir: Path, policy: str) -> Path:
    """Accept both the historical flat layout and the additive policy layout."""
    policy_dir = candidate_dir / policy
    return policy_dir if policy_dir.is_dir() else candidate_dir


def append_team_events(
    generated: pl.DataFrame, accepted_path: Path, events: set[tuple[str, str]]
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Keep accepted team aggregates fixed as new imputation data arrives."""
    accepted = pl.read_csv(accepted_path, schema_overrides={"Distance": pl.String})
    generated = csv_ready(generated)
    if set(accepted.columns) != set(generated.columns):
        raise IBUContractError("relay team candidate schema changed")
    accepted_events = {
        (str(row["Date"])[:10], row["RaceType"]) for row in accepted.to_dicts()
    }
    if events & accepted_events:
        raise IBUContractError("additive relay event already has accepted team rows")
    selected = pl.lit(False)
    for day, kind in events:
        selected = selected | (
            (pl.col("Date").cast(pl.String).str.slice(0, 10) == day)
            & (pl.col("RaceType") == kind)
        )
    additions = generated.filter(selected).select(accepted.columns)
    observed = {(str(row["Date"])[:10], row["RaceType"]) for row in additions.to_dicts()}
    if observed != events:
        raise IBUContractError("generated relay teams do not cover every new event")
    return pl.concat([accepted, additions], how="vertical_relaxed"), additions


def _allowed_derived_events(
    candidate_rows: list[dict[str, str]], mode: str
) -> set[tuple[str, str]] | None:
    if mode != "additive":
        return None
    events = {(row["Date"], row["RaceType"]) for row in candidate_rows}
    # The established engine writes a synthetic season snapshot after the final
    # race. Adding a current-season result may legitimately add, remove, or
    # update those Race=0 rows; no earlier event is authorized to change.
    events.update(
        (f"{int(row['Season']):04d}-05-01", "Offseason")
        for row in candidate_rows
    )
    return events



CHECKPOINT_NAME = "rating_append_checkpoint.json"
CHECKPOINT_SCHEMA = "nordicnumbers.biathlon-accepted-append/v1"


def _producer_runtime():
    return {"python": f"{sys.version_info.major}.{sys.version_info.minor}",
            "polars": pl.__version__, "numpy": np.__version__}


def _membership_receipt(rows):
    members = sorted(tuple(row[field] for field in INPUT_PARITY_FIELDS) for row in rows)
    return {"rows": len(members), "sha256": hashlib.sha256(
        json.dumps(members, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()}


def _promoted_history_sha(rows):
    # Exact same field order/newlines/CSV serialization as promotion._write_rows.
    class Digest:
        def __init__(self): self.hash = hashlib.sha256()
        def write(self, text): self.hash.update(text.encode("utf-8")); return len(text)
    out = Digest()
    writer = csv.DictWriter(out, fieldnames=list(rows[0]), extrasaction="ignore", lineterminator="\n")
    writer.writeheader(); writer.writerows(rows)
    return out.hash.hexdigest()


def _checkpoint(root, policy, engine_sha):
    path = root / CHECKPOINT_NAME
    if not path.exists():
        return {"schema_version": CHECKPOINT_SCHEMA, "policy": policy,
                "engine_sha256": engine_sha, "builder_sha256": _sha256(Path(__file__)),
                "parity_sha256": _sha256(Path(__file__).with_name("biathlon_elo_parity.py")),
                "runtime": _producer_runtime(), "streams": {}, "sha256": None}
    try:
        value = json.loads(path.read_text())
        if (value["schema_version"] != CHECKPOINT_SCHEMA or value["policy"] != policy
                or value["engine_sha256"] != engine_sha
                or value["builder_sha256"] != _sha256(Path(__file__))
                or value["parity_sha256"] != _sha256(Path(__file__).with_name("biathlon_elo_parity.py"))
                or value["runtime"] != _producer_runtime()
                or not isinstance(value["streams"], dict)):
            raise ValueError("checkpoint schema/policy/producer differs")
        value["sha256"] = _sha256(path)
        return value
    except (ValueError, KeyError, TypeError) as error:
        return {"error": str(error), "streams": {}, "sha256": _sha256(path)}


def _checkpoint_baseline(checkpoint, key, rows, history_path, ratings_path, tolerance):
    if checkpoint.get("error"):
        return {"status": "failed", "reason": "invalid_accepted_append_checkpoint", "error": checkpoint["error"]}
    entry = checkpoint["streams"].get(key)
    if entry is None:
        return None  # No prior certificate: original-source baseline is mandatory.
    try:
        anchor = entry["anchor"]
        parity = anchor["parity"]
        if (parity["status"] != "passed" or parity["tolerance"] != tolerance
                or parity.get("verification") != "original_source_full_baseline"
                or parity.get("rating_mismatches") != 0
                or parity.get("missing_rows") != 0 or parity.get("unexpected_rows") != 0):
            raise ValueError("unverified baseline anchor")
        prior_output, prior_input = anchor["output_sha256"], anchor["input_sha256"]
        steps = entry["steps"]
        if not steps:
            raise ValueError("checkpoint lacks accepted transition")
        for step in steps:
            if step["prior_output_sha256"] != prior_output or step["prior_input_sha256"] != prior_input:
                raise ValueError("broken accepted transition chain")
            prior_output, prior_input = step["output_sha256"], step["input_sha256"]
        last = steps[-1]
        if (prior_output != _sha256(ratings_path) or prior_input != _sha256(history_path)
                or last["input_membership"] != _membership_receipt(rows)):
            raise ValueError("accepted input/membership/rating bytes do not match checkpoint")
        return {"status": "passed", "verification": "accepted_incremental_checkpoint",
                "checkpoint_sha256": checkpoint["sha256"], "accepted_input_sha256": prior_input,
                "accepted_output_sha256": prior_output, "input_membership": last["input_membership"]}
    except (ValueError, KeyError, TypeError) as error:
        return {"status": "failed", "reason": "invalid_accepted_append_checkpoint", "error": str(error)}


def validate_promoted_checkpoint(path, policy, root, *, engine_sha, required_keys=(), tolerance=1e-9):
    """Bind promoted bytes to the certificate before/after atomic application."""
    try:
        value = json.loads(path.read_text())
        if (value["schema_version"] != CHECKPOINT_SCHEMA or value["policy"] != policy
                or value["engine_sha256"] != engine_sha
                or value["builder_sha256"] != _sha256(Path(__file__))
                or value["parity_sha256"] != _sha256(Path(__file__).with_name("biathlon_elo_parity.py"))
                or value["runtime"] != _producer_runtime()
                or not set(required_keys) <= set(value["streams"])):
            raise ValueError("wrong checkpoint schema/policy/producer or incomplete stream set")
        value["sha256"] = _sha256(path)
        for key, entry in value["streams"].items():
            sex, stream = key.split("/")
            if sex not in {"M", "L"} or stream not in STREAMS:
                raise ValueError("unrecognized checkpoint stream")
            history = root / ("men_scrape_update.csv" if sex == "M" else "ladies_scrape_update.csv")
            ratings = root / ARTIFACT_NAMES[stream][sex]
            verified = _checkpoint_baseline(value, key, _read_csv(history), history, ratings, tolerance)
            if verified is None or verified["status"] != "passed":
                raise ValueError("checkpoint refers to different promoted input/output or broken transition")
        return value
    except (ValueError, KeyError, TypeError) as error:
        raise IBUContractError(f"invalid promoted append checkpoint: {error}") from error


def build_candidates(
    *,
    candidate_dir: Path,
    individual_dir: Path,
    relay_dir: Path,
    engine_path: Path,
    output_dir: Path,
    aggregator_path: Path | None = None,
    tolerance: float = 1e-9,
) -> dict[str, Any]:
    candidate_dir = candidate_dir.expanduser().resolve()
    individual_dir = individual_dir.expanduser().resolve()
    relay_dir = relay_dir.expanduser().resolve()
    output_dir = _safe_output(output_dir, candidate_dir, individual_dir, relay_dir)
    before = {
        "individual": fingerprint_tree(individual_dir),
        "relay": fingerprint_tree(relay_dir),
    }
    source_before = fingerprint_tree(candidate_dir)
    engine = load_engine(engine_path.expanduser().resolve())
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(
        tempfile.mkdtemp(prefix=f".{output_dir.name}.", dir=output_dir.parent)
    )
    report: dict[str, Any] = {
        "schema_version": REPORT_SCHEMA,
        "status": "passed",
        "tolerance": tolerance,
        "policies": {},
        "relay_team_artifacts": {},
        "source_candidate_fingerprints": {
            "before": source_before,
            "after": None,
        },
        "source_candidates_mutated": False,
        "accepted_fingerprints": {"before": before, "after": None},
        "accepted_data_mutated": False,
        "ready_for_promotion_bundle": False,
        "apply_ready": False,
        "remaining_blockers": [
            "integration with the checksummed promotion-review atomic set"
        ],
        "application": {"status": "disabled", "performed": False},
        "publication": {"status": "disabled"},
    }
    prefix_failed = False
    engine_sha = _sha256(engine_path.expanduser().resolve())
    report["engine_sha256"] = engine_sha
    report["append_checkpoints"] = {}
    try:
        accepted_dirs = {"individual": individual_dir, "relay": relay_dir}
        relay_chronos: dict[str, Any] = {}
        relay_candidate_events: set[tuple[str, str]] = set()
        relay_sex_events = {"M": set(), "L": set()}
        for policy, include_relays in POLICIES.items():
            accepted_dir = accepted_dirs[policy]
            checkpoint = _checkpoint(accepted_dir, policy, engine_sha)
            next_entries = dict(checkpoint.get("streams", {}))
            policy_candidate_dir = _policy_candidate_dir(candidate_dir, policy)
            policy_report: dict[str, Any] = {}
            ratings_dir = staging / "full_ratings" / policy
            for sex, prefix in (("M", "men"), ("L", "ladies")):
                accepted_history = _read_csv(
                    accepted_dir / f"{prefix}_scrape_update.csv"
                )
                event_candidates = _read_csv(
                    policy_candidate_dir / f"{prefix}_results_candidate.csv"
                )
                if event_candidates:
                    spliced, input_report = splice_candidates(
                        accepted_history, event_candidates
                    )
                else:
                    spliced = accepted_history
                    input_report = {
                        "status": "passed",
                        "mode": "no_change",
                        "candidate_rows": 0,
                        "accepted_rows": 0,
                        "missing_rows": 0,
                        "unexpected_rows": 0,
                        "age_excluded_from_identity": True,
                        "missing_examples": [],
                        "unexpected_examples": [],
                    }
                allowed_additive_events = _allowed_derived_events(
                    event_candidates, input_report["mode"]
                )
                if policy == "relay":
                    relay_sex_events[sex].update((row["Date"], row["RaceType"]) for row in event_candidates)
                    relay_candidate_events.update(
                        (row["Date"], row["RaceType"])
                        for row in event_candidates
                    )
                sex_report: dict[str, Any] = {
                    "input_parity": input_report,
                    "streams": {},
                }
                if input_report["status"] != "passed":
                    report["status"] = "failed"
                    policy_report[sex] = sex_report
                    continue
                frame = history_frame(spliced)
                for stream, race_type in STREAMS.items():
                    accepted_path = accepted_dir / ARTIFACT_NAMES[stream][sex]
                    no_change = input_report["mode"] == "no_change"
                    accepted_ratings = accepted_output_frame(accepted_path)
                    baseline = None
                    if (input_report["mode"] == "additive" or checkpoint.get("error")
                            or (no_change and f"{sex}/{stream}" in checkpoint.get("streams", {}))):
                        # Never conceal old drift by just copying accepted rows.
                        # The unmodified replay must first reproduce its prefix.
                        history_path = accepted_dir / f"{prefix}_scrape_update.csv"
                        baseline = _checkpoint_baseline(checkpoint, f"{sex}/{stream}",
                            accepted_history, history_path, accepted_path, tolerance)
                        if baseline is None:
                            baseline = compare_ratings(
                                engine.elo(stream_input(history_frame(accepted_history),
                                    include_relays=include_relays, race_type=race_type)),
                                accepted_ratings, tolerance=tolerance,
                            )
                            baseline["verification"] = "original_source_full_baseline"
                        if baseline["status"] != "passed":
                            report["status"] = "failed"
                            sex_report["streams"][stream] = {
                                "status": "failed", "accepted_prefix_parity": baseline,
                                "reason": baseline.get("reason", "original_source_accepted_prefix_drift"),
                            }
                            prefix_failed = True
                            reason = baseline.get("reason", "original_source_accepted_prefix_drift")
                            report["failure_reason"] = f"{reason}:{policy}/{sex}/{stream}"
                            break
                    if no_change:
                        generated = accepted_ratings
                    elif input_report["mode"] == "additive":
                        generated = engine.elo(stream_input(frame,
                            include_relays=include_relays, race_type=race_type),
                            accepted_prefix=accepted_ratings)
                    else:
                        generated = engine.elo(stream_input(frame,
                            include_relays=include_relays, race_type=race_type))
                    comparison = compare_ratings(
                        generated,
                        accepted_output_frame(accepted_path),
                        tolerance=tolerance,
                        allowed_additive_events=allowed_additive_events,
                    )
                    if baseline is not None:
                        comparison["accepted_prefix_parity"] = baseline
                        comparison["rating_mode"] = "immutable_accepted_prefix_then_original_formula_suffix"
                    comparison["accepted_artifact"] = str(accepted_path)
                    artifact = ratings_dir / ARTIFACT_NAMES[stream][sex]
                    artifact.parent.mkdir(parents=True, exist_ok=True)
                    if no_change:
                        shutil.copyfile(accepted_path, artifact)
                    else:
                        generated.sort(
                            ["Date", "Race", "Place", "ID", "Leg", "RaceType"]
                        ).write_csv(artifact)
                    comparison["candidate"] = _candidate_receipt(
                        artifact, generated.height, staging
                    )
                    if baseline is not None and comparison["status"] == "passed" and input_report["mode"] == "additive":
                        previous = checkpoint.get("streams", {}).get(f"{sex}/{stream}")
                        old_sha, old_input = _sha256(accepted_path), _sha256(history_path)
                        anchor = previous["anchor"] if previous else {
                            "input_sha256": old_input, "output_sha256": old_sha,
                            "input_membership": _membership_receipt(accepted_history), "parity": baseline}
                        counts = stream_input(frame, include_relays=include_relays, race_type=race_type)
                        season_counts = counts.group_by("Season").agg(pl.len().alias("entries")).sort("Season").to_dicts()
                        step = {"prior_input_sha256": old_input, "prior_output_sha256": old_sha,
                            "prior_checkpoint_sha256": checkpoint.get("sha256"),
                            "input_sha256": _promoted_history_sha(spliced),
                            "input_membership": _membership_receipt(spliced),
                            "output_sha256": comparison["candidate"]["sha256"],
                            "output_rows": generated.height, "candidate_vintage_season_entries": season_counts}
                        next_entries[f"{sex}/{stream}"] = {"anchor": anchor,
                            "steps": [*(previous["steps"] if previous else []), step]}
                    sex_report["streams"][stream] = comparison
                    if comparison["status"] != "passed":
                        report["status"] = "failed"
                policy_report[sex] = sex_report


            chrono_report: dict[str, Any] = {}
            elevation_report: dict[str, Any] = {}
            if all(
                policy_report.get(sex, {}).get("input_parity", {}).get("status") == "passed"
                and all(v.get("status") == "passed" for v in policy_report[sex]["streams"].values())
                for sex in ("M", "L")
            ):
                for sex, label in SEXES.items():
                    no_change = policy_report[sex]["input_parity"]["mode"] == "no_change"
                    chrono = (read_chrono(accepted_dir / f"{label}_chrono.csv")
                              if no_change else build_chrono(ratings_dir, sex))
                    candidate_rows = _read_csv(
                        policy_candidate_dir / f"{label}_results_candidate.csv"
                    )
                    if policy_report[sex]["input_parity"]["mode"] == "additive":
                        chrono = preserve_prior_offseason_archives(
                            chrono,
                            accepted_dir / f"{label}_chrono.csv",
                            min(int(row["Season"]) for row in candidate_rows),
                        )
                    comparison = compare_chrono(
                        chrono,
                        accepted_dir / f"{label}_chrono.csv",
                        tolerance,
                        _allowed_derived_events(
                            candidate_rows,
                            policy_report[sex]["input_parity"]["mode"],
                        ),
                    )
                    artifact = staging / "full_chronos" / policy / f"{label}_chrono.csv"
                    artifact.parent.mkdir(parents=True, exist_ok=True)
                    if no_change:
                        shutil.copyfile(accepted_dir / f"{label}_chrono.csv", artifact)
                    else:
                        chrono.write_csv(artifact)
                    if policy == "relay":
                        relay_chronos[sex] = chrono
                    comparison["candidate"] = _candidate_receipt(
                        artifact, chrono.height, staging
                    )
                    chrono_report[sex] = comparison
                    if comparison["status"] != "passed":
                        report["status"] = "failed"
                    elevation = (read_chrono(accepted_dir / f"{label}_chrono_elevation.csv")
                                 if no_change else add_elevation(chrono, accepted_dir / "elevation.csv"))
                    elevation_comparison = compare_elevation(
                        elevation,
                        accepted_dir / f"{label}_chrono_elevation.csv",
                        tolerance,
                        _allowed_derived_events(
                            candidate_rows,
                            policy_report[sex]["input_parity"]["mode"],
                        ),
                    )
                    elevation_artifact = (
                        staging
                        / "full_elevation_chronos"
                        / policy
                        / f"{label}_chrono_elevation.csv"
                    )
                    elevation_artifact.parent.mkdir(parents=True, exist_ok=True)
                    if no_change:
                        shutil.copyfile(accepted_dir / f"{label}_chrono_elevation.csv", elevation_artifact)
                    else:
                        elevation.write_csv(elevation_artifact)
                    elevation_comparison["candidate"] = _candidate_receipt(
                        elevation_artifact, elevation.height, staging
                    )
                    elevation_report[sex] = elevation_comparison
                    if elevation_comparison["status"] != "passed":
                        report["status"] = "failed"
            policy_report["chronos"] = chrono_report
            policy_report["elevation_chronos"] = elevation_report
            report["policies"][policy] = policy_report
            if prefix_failed:
                break
            cp_path = staging / "append_checkpoints" / policy / CHECKPOINT_NAME
            cp_path.parent.mkdir(parents=True, exist_ok=True)
            cp_path.write_text(json.dumps({"schema_version": CHECKPOINT_SCHEMA, "policy": policy,
                "engine_sha256": engine_sha, "builder_sha256": _sha256(Path(__file__)),
                "parity_sha256": _sha256(Path(__file__).with_name("biathlon_elo_parity.py")),
                "runtime": _producer_runtime(), "streams": next_entries}, sort_keys=True, indent=2) + "\n")
            report["append_checkpoints"][policy] = _candidate_receipt(cp_path, len(next_entries), staging)

        relay_event_types = {
            race_type
            for _, race_type in relay_candidate_events
            if "Relay" in race_type
        }
        if relay_event_types and report["status"] != "failed":
            if aggregator_path is None:
                raise IBUContractError(
                    "relay result candidates require the relay aggregator"
                )
            aggregator = load_aggregator(aggregator_path.expanduser().resolve())
            combined = aggregator.create_combined_df(
                relay_chronos["M"], relay_chronos["L"]
            )
            generated_teams = {
                "men_relay": aggregator.process_relay(relay_chronos["M"], "Men's"),
                "ladies_relay": aggregator.process_relay(relay_chronos["L"], "Ladies'"),
                "mixed_relay": aggregator.process_mixed_relay(combined),
                "single_mixed_relay": aggregator.process_single_mixed_relay(combined),
            }
            team_dir = staging / "full_relay_teams"
            for name, frame in generated_teams.items():
                if frame is None:
                    raise IBUContractError(
                        f"relay aggregator returned no {name} artifact"
                    )
                candidate_events = relay_candidate_events
                if name == "men_relay":
                    candidate_events = relay_sex_events["M"]
                elif name == "ladies_relay":
                    candidate_events = relay_sex_events["L"]
                authorized = {
                    event
                    for event in candidate_events
                    if (
                        (name in {"men_relay", "ladies_relay"} and event[1] == "Relay")
                        or (name == "mixed_relay" and event[1] == "Mixed Relay")
                        or (
                            name == "single_mixed_relay"
                            and event[1] == "Single Mixed Relay"
                        )
                    )
                }
                append_only = all(
                    report["policies"]["relay"][sex]["input_parity"]["mode"] in {"additive", "no_change"}
                    for sex in ("M", "L")
                )
                additions = None
                if append_only:
                    frame, additions = append_team_events(frame, relay_dir / TEAM_ARTIFACTS[name], authorized)
                comparison = compare_team_artifact(
                    frame,
                    relay_dir / TEAM_ARTIFACTS[name],
                    tolerance=tolerance,
                    allowed_additive_events=authorized or None,
                )
                artifact = team_dir / TEAM_ARTIFACTS[name]
                artifact.parent.mkdir(parents=True, exist_ok=True)
                ready = csv_ready(frame)
                if append_only:
                    archival = (relay_dir / TEAM_ARTIFACTS[name]).read_bytes()
                    if archival and not archival.endswith(b"\n"):
                        archival += b"\n"
                    artifact.write_bytes(archival + additions.write_csv(include_header=False).encode("utf-8"))
                    comparison["accepted_team_rows_preserved"] = True
                else:
                    ready.write_csv(artifact)
                comparison["candidate"] = _candidate_receipt(
                    artifact, ready.height, staging
                )
                report["relay_team_artifacts"][name] = comparison
                if comparison["status"] != "passed":
                    report["status"] = "failed"

        after = {
            "individual": fingerprint_tree(individual_dir),
            "relay": fingerprint_tree(relay_dir),
        }
        source_after = fingerprint_tree(candidate_dir)
        report["accepted_fingerprints"]["after"] = after
        report["accepted_data_mutated"] = before != after
        report["source_candidate_fingerprints"]["after"] = source_after
        report["source_candidates_mutated"] = source_before != source_after
        if before != after or source_before != source_after:
            report["status"] = "failed"
        if report["status"] == "passed":
            report["no_change"] = all(report["policies"][policy][sex]["input_parity"]["mode"] == "no_change"
                for policy in POLICIES for sex in ("M", "L"))
            report["ready_for_promotion_bundle"] = not report["no_change"]
        with (staging / "rating_chrono_candidate_report.json").open(
            "w", encoding="utf-8"
        ) as handle:
            json.dump(report, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.write("\n")
        staging.replace(output_dir)
        return report
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise


def main() -> int:
    here = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate-dir", type=Path, required=True)
    parser.add_argument("--individual-dir", type=Path, default=here / "excel365")
    parser.add_argument("--relay-dir", type=Path, default=here / "relay" / "excel365")
    parser.add_argument(
        "--engine", dest="engine_path", type=Path, default=here / "elo.py"
    )
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument(
        "--aggregator",
        dest="aggregator_path",
        type=Path,
        default=here / "relay" / "relay_chrono.py",
    )
    parser.add_argument("--tolerance", type=float, default=1e-9)
    args = parser.parse_args()
    try:
        report = build_candidates(**vars(args))
    except IBUContractError as error:
        print(json.dumps({"status": "failed", "error": str(error)}, indent=2))
        return 1
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
