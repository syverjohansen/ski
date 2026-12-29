#!/usr/bin/env python3
"""Build a reviewable Alpine results update without mutating accepted history."""

from __future__ import annotations

import argparse
import json
import tempfile
from datetime import date
from pathlib import Path
from typing import Callable

from alpine_results_deferral import build_deferral, snapshot_inputs, snapshot
from alpine_results_backfill import acquire_backfill
from alpine_results_elo_replay import replay_results
from alpine_results_gap import MissingRace, build_report, find_missing_races
from alpine_results_identity import IdentityError, map_identities
from alpine_provider_readiness import ReadinessError
from alpine_results_promote import promote_results


class ResultsUpdateError(RuntimeError):
    """Raised when a candidate cannot close all completed result gaps."""


class TwoRunViewMigrationRequired(ResultsUpdateError):
    """Expanded observations cannot pass through the legacy rating publisher."""


def _atomic_json(path: Path, value: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rendered = json.dumps(value, indent=2, sort_keys=True) + "\n"
    with tempfile.NamedTemporaryFile(
        "w", encoding="utf-8", dir=path.parent, delete=False
    ) as handle:
        handle.write(rendered)
        temporary = Path(handle.name)
    temporary.replace(path)


def build_results_update(
    *,
    schedule: Path,
    men_chrono: Path,
    ladies_chrono: Path,
    aliases: Path,
    as_of: date,
    output_root: Path,
    fetcher: Callable[[str], bytes] | None = None,
    men_reference: Path | None = None,
    ladies_reference: Path | None = None,
    committed_baseline: Path | None = None,
    participation_bootstrap: Path | None = None,
    participation_bootstrap_sha256: str | None = None,
    acquisition_cache: Path | None = None,
    acquisition_cache_sha256: str | None = None,
    participation_preflight: bool = False,
    provider_readiness: bool = False,
    registry_queue: Path | None = None,
    normalize_source_observations: bool = False,
    source_result_resolutions: Path | None = None,
    participation_reference_manifest: Path | None = None,
    participation_reference_manifest_sha256: str | None = None,
) -> dict[str, object]:
    output_root = output_root.expanduser().resolve()
    output_root.mkdir(parents=True, exist_ok=True)
    if (output_root / "migration-deferral.json").exists():
        raise ResultsUpdateError("migration deferral evidence already exists; use a fresh attempt directory")
    missing, completed_count = find_missing_races(
        schedule, men_chrono, ladies_chrono, as_of
    )
    # Bind the checkpoint read and calendar projection to the same initial Git
    # revision. A concurrent accepted update must reject, never become a newer
    # preimage for an already-consumed checkpoint projection.
    readiness_revision = None
    if provider_readiness:
        from alpine_provider_readiness import git
        readiness_revision = git(men_chrono.parent, 'rev-parse', 'HEAD').decode().strip()
    # Once adopted, validate the complete accepted state before even a no-op.
    from alpine_results_participation import check_normal_checkpoint
    participation_checkpoint = check_normal_checkpoint(men_chrono, ladies_chrono)
    if normalize_source_observations and (participation_checkpoint is None or registry_queue is None):
        raise ResultsUpdateError('result normalization requires adopted checkpoint and shared registry queue')
    if source_result_resolutions is not None and not normalize_source_observations:
        raise ResultsUpdateError('result source resolution requires explicit normalization option')
    readiness_fields = {}
    def save_report(value):
        value.update(readiness_fields)
        _atomic_json(output_root / "report.json", value)
        return value
    if participation_checkpoint:
        expected_reference = participation_checkpoint.get('reference_manifest_sha256')
        if expected_reference:
            from alpine_reference_metadata import load_reference_bundle
            if participation_reference_manifest is None or participation_reference_manifest_sha256 != expected_reference:
                raise ResultsUpdateError('accepted reference metadata authority missing')
            load_reference_bundle(participation_reference_manifest, expected_reference)
        accepted_events = {(e['sex'], e['season'], e['date'], e['race']): e
                           for e in participation_checkpoint['events']}
        if not provider_readiness:
            pending = []
            for gap in missing:
                event = accepted_events.get((gap.sex, gap.season, gap.date, gap.race))
                if event is None:
                    pending.append(gap)
                elif [gap.distance, gap.city, gap.country] not in event['shapes']:
                    raise ResultsUpdateError('accepted participation event context differs from schedule')
            missing = pending
    if provider_readiness:
        if participation_checkpoint is None:
            raise ResultsUpdateError('provider readiness requires accepted participation checkpoint; no bootstrap/state invention')
        from alpine_provider_readiness import prepare, sha
        readiness_fetcher = fetcher
        if acquisition_cache is not None:
            if fetcher is not None:
                raise ResultsUpdateError('choose exact retained cache or fetcher, not both')
            from alpine_results_participation import cached_acquisition_fetcher
            readiness_fetcher = cached_acquisition_fetcher(acquisition_cache, acquisition_cache_sha256)
        readiness, missing, fetcher = prepare(
            schedule=schedule, accepted_root=men_chrono.parent,
            checkpoint=participation_checkpoint, missing=missing, as_of=as_of,
            output=output_root / 'provider-readiness', fetcher=readiness_fetcher,
            expected_revision=readiness_revision)
        schedule = output_root / 'provider-readiness' / readiness['rating_schedule']['file']
        acquisition_cache = None  # The qualified exact bytes are now in the closed fetcher.
        readiness_fields = {
            'provider_readiness': 'provider-readiness/report.json',
            'provider_readiness_sha256': sha((output_root / 'provider-readiness/report.json').read_bytes()),
            'provider_rating_pending': readiness['rating_pending'],
            'calendar_promotion_ready': readiness['calendar_promotion_ready'],
            'source_pending_race_count': readiness['rating_withheld_events'],
        }
    if registry_queue is not None and participation_checkpoint is None:
        raise ResultsUpdateError('registry queue requires accepted participation checkpoint; no bootstrap/state invention')
    gap_report = build_report(missing, as_of=as_of, completed_count=completed_count)
    _atomic_json(output_root / "gap-report.json", gap_report)
    if not missing:
        report: dict[str, object] = {
            "schema_version": "nordicnumbers.alpine-results-update/v1",
            "as_of": as_of.isoformat(),
            "status": "waiting_for_results" if readiness_fields.get("provider_rating_pending") else "no_changes",
            "completed_schedule_races": completed_count,
            "missing_race_count": 0,
        }
        return save_report(report)

    preservation_paths = {"schedule": schedule, "men_chrono": men_chrono,
                          "ladies_chrono": ladies_chrono, "aliases": aliases}
    participation_mode = participation_checkpoint is not None or participation_bootstrap is not None
    if men_reference is not None and not participation_mode:
        preservation_paths["men_reference"] = men_reference
    if ladies_reference is not None and not participation_mode:
        preservation_paths["ladies_reference"] = ladies_reference
    # Hash-only preservation proof. A failure can never become a typed deferral;
    # legacy mocks/other paths still fail or proceed under their existing gates.
    try:
        preservation_before = snapshot_inputs(preservation_paths)
    except (OSError, ValueError):
        preservation_before = None

    try:
        baseline_before = snapshot(committed_baseline, limit=4096) if committed_baseline is not None else None
    except (OSError, ValueError):
        baseline_before = None

    acquisition_arguments: dict[str, object] = {
        "schedule": schedule,
        "men_chrono": men_chrono,
        "ladies_chrono": ladies_chrono,
        "as_of": as_of,
        "output_dir": output_root / "acquisition",
    }
    if normalize_source_observations:
        acquisition_arguments['normalize_source_observations'] = True
    if participation_checkpoint is not None:
        acquisition_arguments['missing_override'] = missing
    if acquisition_cache is not None:
        if fetcher is not None:
            raise ResultsUpdateError('choose exact retained cache or fetcher, not both')
        from alpine_results_participation import cached_acquisition_fetcher
        acquisition_arguments['fetcher'] = cached_acquisition_fetcher(acquisition_cache, acquisition_cache_sha256)
    elif fetcher is not None:
        acquisition_arguments["fetcher"] = fetcher
    acquisition = acquire_backfill(**acquisition_arguments)
    if participation_checkpoint is not None or participation_bootstrap is not None:
        from alpine_results_participation import build_participation_candidate
        try:
            promotion = build_participation_candidate(
                acquisition_root=output_root / 'acquisition', expected_missing=missing, schedule=schedule,
                men_chrono=men_chrono, ladies_chrono=ladies_chrono, aliases=aliases,
                as_of=as_of, output_root=output_root / 'participation',
                preflight_only=participation_preflight,
                reference_manifest=participation_reference_manifest,
                reference_manifest_sha256=participation_reference_manifest_sha256,
                men_reference=men_reference, ladies_reference=ladies_reference,
                bootstrap=participation_bootstrap,
                bootstrap_sha256=participation_bootstrap_sha256,
                registry_queue=registry_queue,
                normalize_source_observations=normalize_source_observations,
                source_result_resolutions=source_result_resolutions,
                registry=(men_chrono.parent / 'athlete_registry.csv')
                         if (men_chrono.parent / 'athlete_registry.csv').is_file() else None)
        except Exception as exc:
            _atomic_json(output_root / 'report.json', {
                'schema_version': 'nordicnumbers.alpine-results-update/v1',
                'status': 'blocked_participation_authority', 'publication_ready': False,
                'error': f'{type(exc).__name__}: {exc}'})
            raise
        if promotion.get('status') in {'identity_pending','source_result_pending'}:
            report={'schema_version':'nordicnumbers.alpine-results-update/v1','status':promotion['status'],'failure_class':'result_observation_conflict' if promotion['status']=='source_result_pending' else 'identity_mismatch','as_of':as_of.isoformat(),'completed_schedule_races':completed_count,'registry_intake':'participation/registry-intake/report.json','registry_intake_sha256':promotion['registry_intake_sha256'],'replayed_result_rows':0,'canonical_rating_pending':True,'missing_race_count_before':len(missing),'missing_race_count_after':len(missing)}
            return save_report(report)
        if participation_preflight:
            report = {'schema_version': 'nordicnumbers.alpine-results-update/v1',
                      'status': 'preflight', 'as_of': as_of.isoformat(),
                      'preflight_file': 'participation/preflight.json',
                      'rating_generation_performed': False, 'publication_ready': False}
            return save_report(report)
        report = {
            'schema_version': 'nordicnumbers.alpine-results-update/v1',
            'status': 'candidate', 'as_of': as_of.isoformat(),
            'participation_promotion': 'participation/promotion/report.json',
            'participation_promotion_sha256': __import__('hashlib').sha256(
                (output_root / 'participation/promotion/report.json').read_bytes()).hexdigest(),
            'missing_race_count_before': len(missing), 'missing_race_count_after': promotion.get('registry_withheld_events',0),
            'completed_schedule_races': completed_count,
            'acquired_race_count': acquisition['acquired_race_count'],
            'acquired_result_rows': acquisition['acquired_result_rows'],
            'replayed_result_rows': promotion['transitions'],
            'promotion': promotion,
            **({'registry_intake':'participation/registry-intake/report.json','registry_intake_sha256':promotion['registry_intake_sha256']} if promotion.get('registry_intake') else {})}
        return save_report(report)
    if acquisition.get("requires_rating_performance_view_migration"):
        blocked = {
            "schema_version": "nordicnumbers.alpine-results-update/v1",
            "as_of": as_of.isoformat(),
            "status": "blocked_two_run_view_migration",
            "acquisition_report": "acquisition/report.json",
            "reason": "expanded rating field must not use legacy classified-only replay",
            "publication_ready": False,
            "rating_generation_performed": False,
        }
        try:
            receipt = build_deferral(paths=preservation_paths, before=preservation_before,
                                     acquisition=acquisition, missing=missing, as_of=as_of,
                                     output_root=output_root, committed_baseline=committed_baseline,
                                     baseline_before=baseline_before)
            _atomic_json(output_root / "migration-deferral.json", receipt)
            blocked["migration_deferral"] = {"file": "migration-deferral.json",
                                             **snapshot(output_root / "migration-deferral.json")}
        except Exception as exc:
            # The migration guard is never bypassed, nor is a generic failure
            # authenticated as a deferral when its evidence cannot be sealed.
            blocked["deferral_evidence_error"] = f"{type(exc).__name__}: {exc}"
        _atomic_json(output_root / "report.json", blocked)
        raise TwoRunViewMigrationRequired(
            "Two-run participation/rating views retained under acquisition; "
            "legacy classified-only Elo promotion is blocked pending the "
            "reviewed rating-state/performance-view migration"
        )
    identity = map_identities(
        results=output_root / "acquisition/results.csv",
        men_chrono=men_chrono,
        ladies_chrono=ladies_chrono,
        aliases_path=aliases,
        output_dir=output_root / "identity",
        men_reference=men_reference,
        ladies_reference=ladies_reference,
    )
    replay = replay_results(
        mapped_results=output_root / "identity/mapped_results.csv",
        men_chrono=men_chrono,
        ladies_chrono=ladies_chrono,
        output_dir=output_root / "replay",
        men_reference=men_reference,
        ladies_reference=ladies_reference,
    )
    season = int(replay["season"])
    promotion = promote_results(
        men_chrono=men_chrono,
        ladies_chrono=ladies_chrono,
        men_rows=output_root / "replay/men_elo_rows.csv",
        ladies_rows=output_root / "replay/ladies_elo_rows.csv",
        expected_season=season,
        output_dir=output_root / "promotion",
    )
    remaining, promoted_completed_count = find_missing_races(
        schedule,
        output_root / "promotion/men_chrono.csv",
        output_root / "promotion/ladies_chrono.csv",
        as_of,
    )
    if remaining:
        raise ResultsUpdateError(
            "promoted candidate still has completed gaps: "
            + ", ".join(_gap_label(item) for item in remaining)
        )

    report = {
        "schema_version": "nordicnumbers.alpine-results-update/v1",
        "as_of": as_of.isoformat(),
        "status": "candidate",
        "season": season,
        "completed_schedule_races": promoted_completed_count,
        "missing_race_count_before": len(missing),
        "missing_race_count_after": 0,
        "acquired_race_count": acquisition["acquired_race_count"],
        "acquired_result_rows": acquisition["acquired_result_rows"],
        "unique_fis_athletes": identity["unique_fis_athletes"],
        "identity_match_methods": identity["match_methods"],
        "replayed_result_rows": replay["result_rows"],
        "promotion_outputs": promotion["outputs"],
    }
    _atomic_json(output_root / "report.json", report)
    return report


def _gap_label(item: MissingRace) -> str:
    return f"{item.date}/{item.sex}/race-{item.race}"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider-readiness", action="store_true",
                        help="Verify complete provider event identity; retain pending observations and protect accepted native prefix")
    parser.add_argument('--normalize-source-observations', action='store_true',
                        help='Opt-in typed whole-source duplicate admission; no chosen outcomes')
    parser.add_argument('--source-result-resolutions', type=Path,
                        help='Accepted Git complete-corrected-source review decisions')
    parser.add_argument("--registry-queue", type=Path, help="Shared durable review queue; adopted participation path only")
    parser.add_argument("--schedule", required=True, type=Path)
    parser.add_argument("--men-chrono", required=True, type=Path)
    parser.add_argument("--ladies-chrono", required=True, type=Path)
    parser.add_argument("--aliases", required=True, type=Path)
    parser.add_argument("--as-of", required=True, type=date.fromisoformat)
    parser.add_argument("--output-root", required=True, type=Path)
    parser.add_argument("--committed-baseline", type=Path,
                        help="Pre-stage committed schedule provenance sidecar for typed deferral")
    parser.add_argument('--participation-bootstrap', type=Path,
                        help='Separately reviewed exact initial accepted-state authority')
    parser.add_argument('--participation-bootstrap-sha256',
                        help='Independent reviewed bootstrap byte hash; no implicit adoption')
    parser.add_argument('--acquisition-cache', type=Path,
                        help='Exact retained acquisition directory; no network fallback')
    parser.add_argument('--acquisition-cache-sha256',
                        help='Independent retained acquisition/report.json hash')
    parser.add_argument('--participation-reference-manifest', type=Path)
    parser.add_argument('--participation-reference-manifest-sha256')
    parser.add_argument('--participation-preflight', action='store_true',
                        help='Source/identity/prior metadata only; never rate or promote')
    parser.add_argument("--men-reference", type=Path)
    parser.add_argument("--ladies-reference", type=Path)
    parser.add_argument(
        "--allow-network",
        action="store_true",
        help="Required acknowledgement before contacting FIS when gaps exist",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    missing, _ = find_missing_races(
        args.schedule, args.men_chrono, args.ladies_chrono, args.as_of
    )
    if missing and not args.allow_network and args.acquisition_cache is None:
        raise ResultsUpdateError("result acquisition requires --allow-network")
    try:
        report = build_results_update(
            schedule=args.schedule,
            men_chrono=args.men_chrono,
            ladies_chrono=args.ladies_chrono,
            aliases=args.aliases,
            as_of=args.as_of,
            output_root=args.output_root,
            committed_baseline=args.committed_baseline,
            participation_preflight=args.participation_preflight,
            provider_readiness=args.provider_readiness,
            registry_queue=args.registry_queue,
            normalize_source_observations=args.normalize_source_observations,
            source_result_resolutions=args.source_result_resolutions,
            participation_reference_manifest=args.participation_reference_manifest,
            participation_reference_manifest_sha256=args.participation_reference_manifest_sha256,
            acquisition_cache=args.acquisition_cache,
            acquisition_cache_sha256=args.acquisition_cache_sha256,
            participation_bootstrap=args.participation_bootstrap,
            participation_bootstrap_sha256=args.participation_bootstrap_sha256,
            men_reference=args.men_reference,
            ladies_reference=args.ladies_reference,
        )
    except TwoRunViewMigrationRequired:
        # build_results_update already retained the precise closed-gate receipt.
        raise
    except Exception as exc:
        evidence = {'failure_class': 'unknown_failure'}
        provider_path = args.output_root / 'provider-readiness/report.json'
        if provider_path.is_file():
            raw = provider_path.read_bytes()
            source = json.loads(raw)
            if source.get('schema_version') == 'nordicnumbers.provider-result-readiness/v1':
                evidence = {'provider_readiness': 'provider-readiness/report.json',
                            'provider_readiness_sha256': __import__('hashlib').sha256(raw).hexdigest(),
                            'provider_failure_class': source.get('failure_class'),
                            'failure_class': 'unknown_failure'}
                if isinstance(exc, ReadinessError) and source.get('fatal') is True:
                    evidence['failure_class'] = 'invalid'
        if isinstance(exc, IdentityError):
            evidence.update(failure_class='identity_mismatch',
                            error_code='identity_resolution_failed')
        _atomic_json(
            args.output_root / "report.json",
            {
                **evidence,
                "schema_version": "nordicnumbers.alpine-results-update/v1",
                "as_of": args.as_of.isoformat(),
                "status": "failed",
                "error": f"{type(exc).__name__}: {exc}",
            },
        )
        raise
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
