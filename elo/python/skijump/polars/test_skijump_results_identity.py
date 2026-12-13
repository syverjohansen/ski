from __future__ import annotations

import csv
from pathlib import Path

import sys

# The fixture writer uses the same sibling registry module as the consumer.
_SHARED_REGISTRY = Path(__file__).resolve().parents[2] / "ski" / "polars"
if str(_SHARED_REGISTRY) not in sys.path:
    sys.path.insert(0, str(_SHARED_REGISTRY))

import pytest

from skijump_results_identity import IdentityError, map_identities


RESULT_FIELDS = [
    "date",
    "sex",
    "season",
    "race",
    "event_kind",
    "city",
    "country",
    "hill_size",
    "race_type",
    "championship",
    "place",
    "team_name",
    "team_nation",
    "member_order",
    "fis_competitor_id",
    "fis_code",
    "name",
    "birth_year",
    "nation",
    "source_url",
    "source_sha256",
]
HISTORY_FIELDS = ["Date", "Skier", "Nation", "ID"]
ALIAS_FIELDS = [
    "fis_competitor_id",
    "fis_code",
    "fis_name",
    "canonical_sex",
    "canonical_id",
    "canonical_name",
]


def write_csv(path: Path, fields: list[str], rows: list[dict[str, object]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    return path


def result_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "date": "2025-11-22",
        "sex": "M",
        "season": "2026",
        "race": "1",
        "event_kind": "individual",
        "city": "Lillehammer",
        "country": "Norway",
        "hill_size": "140",
        "race_type": "Large",
        "championship": "0",
        "place": "1",
        "team_name": "",
        "team_nation": "",
        "member_order": "",
        "fis_competitor_id": "101",
        "fis_code": "7001",
        "name": "JUMPER One",
        "birth_year": "1998",
        "nation": "AUT",
        "source_url": "https://example.invalid/results",
        "source_sha256": "a" * 64,
    }
    row.update(overrides)
    return row


def source_bundle(
    tmp_path: Path,
    *,
    results: list[dict[str, object]],
    men: list[dict[str, object]],
    ladies: list[dict[str, object]],
    aliases: list[dict[str, object]] | None = None,
) -> dict[str, Path]:
    source = tmp_path / "source"
    return {
        "results": write_csv(source / "results.csv", RESULT_FIELDS, results),
        "men_history": write_csv(source / "men.csv", HISTORY_FIELDS, men),
        "ladies_history": write_csv(source / "ladies.csv", HISTORY_FIELDS, ladies),
        "aliases_path": write_csv(source / "aliases.csv", ALIAS_FIELDS, aliases or []),
    }


def history(name: str, athlete_id: str, nation: str = "Austria") -> dict[str, str]:
    return {"Date": "2025-01-01", "Skier": name, "Nation": nation, "ID": athlete_id}


def team_rows() -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    members = [
        ("TEAM ONE", "AUT", "1", "201", "8001", "MEMBER One"),
        ("TEAM ONE", "AUT", "2", "202", "8002", "MEMBER Two"),
        ("TEAM TWO", "GER", "1", "203", "8003", "MEMBER Three"),
        ("TEAM TWO", "GER", "2", "204", "8004", "MEMBER Four"),
    ]
    for index, (team, nation, order, fis_id, fis_code, name) in enumerate(members):
        rows.append(
            result_row(
                sex="Mixed",
                race="2",
                event_kind="team",
                place="1" if index < 2 else "2",
                team_name=team,
                team_nation=nation,
                member_order=order,
                fis_competitor_id=fis_id,
                fis_code=fis_code,
                name=name,
                nation=nation,
            )
        )
    return rows


def test_maps_individual_and_infers_mixed_member_sexes(tmp_path: Path) -> None:
    sources = source_bundle(
        tmp_path,
        results=[result_row(), *team_rows()],
        men=[
            history("JUMPER One", "1"),
            history("MEMBER Two", "2"),
            history("MEMBER Four", "4", "Germany"),
        ],
        ladies=[
            history("MEMBER One", "11"),
            history("MEMBER Three", "13", "Germany"),
        ],
    )
    report = map_identities(**sources, output_dir=tmp_path / "identity")
    assert report["status"] == "mapped"
    assert report["replay_eligible"] is True
    assert report["resolved_fis_athletes"] == 5
    with (tmp_path / "identity" / "mapped_results.csv").open(
        encoding="utf-8", newline=""
    ) as handle:
        rows = list(csv.DictReader(handle))
    assert [row["canonical_sex"] for row in rows[1:]] == ["L", "M", "L", "M"]


def test_reviewed_alias_requires_exact_fis_identity(tmp_path: Path) -> None:
    alias = {
        "fis_competitor_id": "101",
        "fis_code": "7001",
        "fis_name": "JUMPER One",
        "canonical_sex": "M",
        "canonical_id": "9",
        "canonical_name": "Canonical Jumper",
    }
    sources = source_bundle(
        tmp_path,
        results=[result_row()],
        men=[history("Canonical Jumper", "9")],
        ladies=[],
        aliases=[alias],
    )
    report = map_identities(**sources, output_dir=tmp_path / "identity")
    assert report["match_methods"] == {"reviewed_alias": 1}

    changed = source_bundle(
        tmp_path / "changed",
        results=[result_row(name="CHANGED NAME")],
        men=[history("Canonical Jumper", "9")],
        ladies=[],
        aliases=[alias],
    )
    with pytest.raises(IdentityError, match="FIS identity changed"):
        map_identities(**changed, output_dir=tmp_path / "changed-output")


def test_unresolved_identity_is_reported_and_blocks_replay(tmp_path: Path) -> None:
    sources = source_bundle(
        tmp_path,
        results=[result_row(name="UNKNOWN Athlete")],
        men=[history("Someone Else", "1")],
        ladies=[],
    )
    report = map_identities(**sources, output_dir=tmp_path / "identity")
    assert report["status"] == "blocked"
    assert report["unresolved_fis_athletes"] == 1
    assert report["replay_eligible"] is False
    with (tmp_path / "identity" / "unresolved_identities.csv").open(
        encoding="utf-8", newline=""
    ) as handle:
        unresolved = list(csv.DictReader(handle))
    assert unresolved[0]["reason"] == "missing"


def test_same_name_in_both_sexes_is_ambiguous_for_mixed_event(tmp_path: Path) -> None:
    rows = team_rows()
    rows[0]["name"] = "SAME Name"
    sources = source_bundle(
        tmp_path,
        results=rows,
        men=[
            history("SAME Name", "1"),
            history("MEMBER Two", "2"),
            history("MEMBER Four", "4"),
        ],
        ladies=[
            history("SAME Name", "11"),
            history("MEMBER Three", "13"),
        ],
    )
    report = map_identities(**sources, output_dir=tmp_path / "identity")
    assert report["unresolved_fis_athletes"] == 1
    with (tmp_path / "identity" / "unresolved_identities.csv").open(
        encoding="utf-8", newline=""
    ) as handle:
        unresolved = list(csv.DictReader(handle))
    assert unresolved[0]["reason"] == "ambiguous"
    assert "M:1:SAME Name" in unresolved[0]["candidate_identities"]
    assert "L:11:SAME Name" in unresolved[0]["candidate_identities"]


def test_malformed_team_membership_fails_closed(tmp_path: Path) -> None:
    rows = team_rows()
    rows[1]["fis_competitor_id"] = rows[0]["fis_competitor_id"]
    sources = source_bundle(
        tmp_path,
        results=rows,
        men=[history("MEMBER Two", "2"), history("MEMBER Four", "4")],
        ladies=[history("MEMBER One", "11"), history("MEMBER Three", "13")],
    )
    with pytest.raises(IdentityError, match="appears twice"):
        map_identities(**sources, output_dir=tmp_path / "identity")


def test_output_cannot_be_inside_source_directory(tmp_path: Path) -> None:
    sources = source_bundle(
        tmp_path,
        results=[result_row()],
        men=[history("JUMPER One", "1")],
        ladies=[],
    )
    with pytest.raises(IdentityError, match="cannot be inside"):
        map_identities(
            **sources,
            output_dir=sources["results"].parent / "identity",
        )


def test_pia_stuetz_uses_reviewed_historical_identity(tmp_path: Path) -> None:
    alias_path = Path(__file__).parent / "excel365/fis_identity_aliases.csv"
    with alias_path.open(encoding="utf-8", newline="") as handle:
        aliases = [
            row
            for row in csv.DictReader(handle)
            if row["fis_competitor_id"] == "273020"
        ]
    assert len(aliases) == 1
    sources = source_bundle(
        tmp_path,
        results=[
            result_row(
                sex="L",
                fis_competitor_id="273020",
                fis_code="220170",
                name="STUETZ Pia",
                birth_year="2009",
            )
        ],
        men=[],
        ladies=[history("Pia Stütz", "570")],
        aliases=aliases,
    )
    report = map_identities(**sources, output_dir=tmp_path / "identity")
    assert report["replay_eligible"] is True
    assert report["unresolved_fis_athletes"] == 0
    assert report["match_methods"] == {"reviewed_alias": 1}
    with (tmp_path / "identity/mapped_results.csv").open() as handle:
        row = next(csv.DictReader(handle))
    assert row["canonical_athlete_id"] == "570"
    assert row["canonical_name"] == "Pia Stütz"


@pytest.mark.parametrize(
    "left,right",
    [
        ("STUETZ Pia", "Pia Stütz"),
        ("HOERL Jan", "Jan Hörl"),
        ("MUEHLBACHER Julia", "Julia Mühlbacher"),
        ("STRAßER Leo", "Leo Strasser"),
        ("ØSTVOLD Benjamin", "Benjamin Oestvold"),
    ],
)
def test_transliterations_have_the_same_key(left, right):
    from skijump_results_identity import normalized_name

    assert normalized_name(left) == normalized_name(right)


def test_normalizer_collision_still_blocks(tmp_path):
    sources = source_bundle(
        tmp_path,
        results=[result_row(name="Pia Stütz", sex="L")],
        men=[],
        ladies=[history("Pia Stütz", "570"), history("Pia Stutz", "571")],
    )
    report = map_identities(**sources, output_dir=tmp_path / "identity")
    assert report["replay_eligible"] is False


def test_past_results_establish_reusable_id_despite_different_name(tmp_path):
    from skijump_identity_history import historical_match
    from skijump_results_identity import normalized_name

    html = (
        Path(__file__).parent / "tests/fixtures/pia-stuetz-biography.html"
    ).read_bytes()
    prior = [
        dict(
            history("Pia Stütz", "570"),
            Date=day,
            City="Lillehammer",
            RaceType=kind,
            Birthday="2009-05-11",
            Place=place,
        )
        for day, kind, place in [
            ("2026-03-04", "Normal", "32"),
            ("2026-03-06", "Team Normal", "2"),
        ]
    ]
    observed = result_row(
        sex="L",
        name="RENAMED Athlete",
        birth_year="2009",
        date="2026-11-28",
        fis_competitor_id="273020",
        fis_code="220170",
    )
    sources = source_bundle(tmp_path, results=[observed], men=[], ladies=[])
    write_csv(sources["ladies_history"], list(prior[0]), prior)
    original = {key: path.read_bytes() for key, path in sources.items()}
    report = map_identities(
        **sources, output_dir=tmp_path / "identity", biography_fetcher=lambda _: html
    )
    assert report["match_methods"] == {"historical_results": 1}
    assert report["replay_eligible"] is True
    assert {key: path.read_bytes() for key, path in sources.items()} == original
    saved = tmp_path / "identity/source_id_registry.csv"
    with saved.open() as handle:
        assert next(csv.DictReader(handle))["canonical_id"] == "570"
    # Subsequent runs use the official ID, even after another name change.
    write_csv(sources["results"], RESULT_FIELDS, [dict(observed, name="ANOTHER Name")])
    report = map_identities(
        **sources, output_dir=tmp_path / "again", registry_path=saved
    )
    assert report["match_methods"] == {"persisted_source_id": 1}
    write_csv(sources["results"], RESULT_FIELDS, [dict(observed, fis_code="999")])
    with pytest.raises(IdentityError, match="persisted FIS identity"):
        map_identities(**sources, output_dir=tmp_path / "bad-code", registry_path=saved)
    # A single result, only team results, future results, and conflicting races
    # cannot establish a historical mapping.
    variants = [
        prior[:1],
        prior[1:],
        [dict(r, Date="2027-03-04") for r in prior],
        [dict(prior[0], Place="31"), prior[1]],
        prior + [dict(r, ID="571") for r in prior],
    ]
    for rows in variants:
        key, _ = historical_match(
            html, observed, [("L", r) for r in rows], "2026-11-28", normalized_name
        )
        assert key is None
    # Duplicate biography rows do not count as independent supporting races.
    key, proof = historical_match(
        html,
        dict(observed, birth_year="2008"),
        [("L", r) for r in prior],
        "2026-11-28",
        normalized_name,
    )
    assert key is None
    assert proof["reason"] == "biography_identity_mismatch"


def test_same_name_with_wrong_birth_year_stays_unresolved(tmp_path):
    sources = source_bundle(tmp_path, results=[result_row()], men=[], ladies=[])
    prior = dict(history("JUMPER One", "1"), Birthday="1997-01-01")
    write_csv(sources["men_history"], list(prior), [prior])
    report = map_identities(**sources, output_dir=tmp_path / "identity")
    assert report["replay_eligible"] is False


def test_reviewed_id_with_bad_legacy_dob_is_flagged_and_not_cached(tmp_path):
    alias = dict(
        fis_competitor_id="101",
        fis_code="7001",
        fis_name="JUMPER One",
        canonical_sex="M",
        canonical_id="1",
        canonical_name="JUMPER One",
    )
    sources = source_bundle(
        tmp_path, results=[result_row()], men=[], ladies=[], aliases=[alias]
    )
    prior = dict(history("JUMPER One", "1"), Birthday="1972-01-01")
    write_csv(sources["men_history"], list(prior), [prior])
    report = map_identities(**sources, output_dir=tmp_path / "identity")
    assert report["replay_eligible"] is True
    assert report["persisted_source_ids"] == 0
    assert report["metadata_conflicts"][0]["canonical_id"] == "1"


def test_same_athlete_across_races_can_reuse_id_learned_in_batch(tmp_path):
    sources = source_bundle(
        tmp_path,
        results=[result_row(), result_row(date="2025-11-23", race="2")],
        men=[history("One Jumper", "1")],
        ladies=[],
    )
    write_csv(
        sources["men_history"],
        HISTORY_FIELDS + ["Birthday"],
        [{**history("One Jumper", "1"), "Birthday": "1998-01-01"}],
    )
    report = map_identities(**sources, output_dir=tmp_path / "mapped")
    assert report["replay_eligible"]
    assert report["result_rows"] == 2
    mapped = list(csv.DictReader((tmp_path / "mapped/mapped_results.csv").open()))
    assert [r["canonical_athlete_id"] for r in mapped] == ["1", "1"]
    assert [r["identity_match_method"] for r in mapped] == [
        "unique_normalized_name",
        "persisted_source_id",
    ]


def write_unified(path, **changes):
    from cross_country_athlete_registry import SEED_FIELDS_WITH_LOCAL_ID
    row={k:'' for k in SEED_FIELDS_WITH_LOCAL_ID}
    row.update(Name='One Jumper',Country='Austria',Sex='M',LocalID='11',FIScompetitorID='101',FIScode='7001')
    row.update(changes)
    return write_csv(path,list(SEED_FIELDS_WITH_LOCAL_ID),[row])


def test_unified_sibling_registry_uses_existing_history_and_preserves_sources(tmp_path):
    import hashlib
    inputs=source_bundle(tmp_path,results=[result_row(name='DIFFERENT Source Spelling')],men=[history('One Jumper','11')],ladies=[])
    registry=write_unified(inputs['men_history'].parent/'athlete_registry.csv')
    before={p:hashlib.sha256(p.read_bytes()).hexdigest() for p in [*inputs.values(),registry]}
    output=tmp_path/'mapped';report=map_identities(**inputs,output_dir=output)
    assert report['match_methods']=={'unified_provider_binding':1}
    with (output/'mapped_results.csv').open() as f:row=next(csv.DictReader(f))
    assert (row['canonical_athlete_id'],row['canonical_name'],row['canonical_nation'])==('11','One Jumper','Austria')
    assert before=={p:hashlib.sha256(p.read_bytes()).hexdigest() for p in before}


@pytest.mark.parametrize('changes',[{'FIScode':'999'},{'Sex':'L'}])
def test_unified_provider_identity_conflicts_reject(tmp_path,changes):
    inputs=source_bundle(tmp_path,results=[result_row()],men=[history('One Jumper','11')],ladies=[])
    write_unified(inputs['men_history'].parent/'athlete_registry.csv',**changes)
    with pytest.raises(IdentityError,match='code/sex'):map_identities(**inputs,output_dir=tmp_path/'mapped')


def test_unified_missing_history_does_not_choose_homonym_or_fetch_biography(tmp_path):
    inputs=source_bundle(tmp_path,results=[result_row()],men=[history('One Jumper','12')],ladies=[])
    write_unified(inputs['men_history'].parent/'athlete_registry.csv')
    def forbidden(_):raise AssertionError('known identity must not be replaced by profile fallback')
    output=tmp_path/'mapped';report=map_identities(**inputs,output_dir=output,biography_fetcher=forbidden)
    assert report['unresolved_fis_athletes']==1
    with (output/'unresolved_identities.csv').open() as f:row=next(csv.DictReader(f))
    assert row['reason']=='known_registry_identity_missing_supplied_history'


def test_unified_provider_only_row_has_no_canonical_history_or_default(tmp_path):
    inputs=source_bundle(tmp_path,results=[result_row(name='UNSEEN Source')],men=[history('Other Person','12')],ladies=[])
    write_unified(inputs['men_history'].parent/'athlete_registry.csv',LocalID='',**{'A-tier':'0'})
    report=map_identities(**inputs,output_dir=tmp_path/'mapped')
    assert report['resolved_fis_athletes']==0


def test_unified_does_not_replace_retained_reviewed_local_binding(tmp_path):
    alias={'fis_competitor_id':'101','fis_code':'7001','fis_name':'JUMPER One','canonical_sex':'M','canonical_id':'12','canonical_name':'Other Jumper'}
    inputs=source_bundle(tmp_path,results=[result_row()],men=[history('One Jumper','11'),history('Other Jumper','12')],ladies=[],aliases=[alias])
    write_unified(inputs['men_history'].parent/'athlete_registry.csv')
    with pytest.raises(IdentityError,match='retained accepted binding'):map_identities(**inputs,output_dir=tmp_path/'mapped')
