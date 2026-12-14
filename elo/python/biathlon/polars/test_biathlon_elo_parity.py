from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from biathlon_elo_parity import (
    HISTORY_FIELDS,
    compare_ratings,
    run_parity,
    splice_candidates,
)
from ibu_source_contract import IBUContractError


def row(**updates: str) -> dict[str, str]:
    result = {
        "Date": "2025-12-02",
        "City": "Östersund",
        "Country": "Sweden",
        "Event": "World Cup",
        "Distance": "15",
        "RaceType": "Individual",
        "MassStart": "0",
        "Season": "2026",
        "Race": "4",
        "Place": "1",
        "Skier": "Test Athlete",
        "Nation": "Sweden",
        "ID": "10",
        "Sex": "L",
        "Birthday": "2000-01-01T00:00:00.000000",
        "Leg": "0",
        "Age": "25.91786447638604",
        "Exp": "3",
    }
    result.update(updates)
    return result


def test_splice_aligns_target_race_number_and_ignores_float_rendering() -> None:
    accepted = [row(), row(Date="2024-01-01", Race="1", ID="20")]
    candidate = [row(Race="2", Age="25.917864476386042")]
    spliced, report = splice_candidates(accepted, candidate)
    assert report["status"] == "passed"
    assert report["age_excluded_from_identity"] is True
    replacement = next(item for item in spliced if item["ID"] == "10")
    assert replacement["Race"] == "4"
    assert replacement["Age"] == "25.917864476386042"


def test_splice_fails_closed_on_result_identity_difference() -> None:
    spliced, report = splice_candidates([row()], [row(ID="999")])
    assert spliced == []
    assert report["status"] == "failed"
    assert report["missing_rows"] == 1
    assert report["unexpected_rows"] == 1


def test_splice_appends_genuinely_additive_event_with_explicit_number() -> None:
    accepted = [row(Date="2024-01-01", Race="1", ID="20")]
    candidate = [row(Race="3", Age="25.917864476386042")]

    spliced, report = splice_candidates(accepted, candidate)

    assert report["status"] == "passed"
    assert report["mode"] == "additive"
    appended = next(item for item in spliced if item["ID"] == "10")
    assert appended["Race"] == "3"


def test_splice_rejects_mixed_additive_and_replacement_batch() -> None:
    accepted = [row(), row(Date="2024-01-01", Race="1", ID="20")]
    candidate = [row(), row(Date="2025-12-03", Race="5", ID="30")]
    with pytest.raises(IBUContractError, match="mixes additive and replacement"):
        splice_candidates(accepted, candidate)


def rating_frame(elo: float, pelo: float, *, athlete_id: str = "10") -> pl.DataFrame:
    return pl.DataFrame({
        "Date": ["2025-12-02"],
        "Season": [2026],
        "Race": [4],
        "Place": [1],
        "ID": [athlete_id],
        "RaceType": ["Individual"],
        "Leg": [0],
        "Pelo": [pelo],
        "Elo": [elo],
    })


def test_rating_comparison_accepts_only_bounded_numeric_noise() -> None:
    passed = compare_ratings(
        rating_frame(1400.0 + 2e-13, 1390.0),
        rating_frame(1400.0, 1390.0),
        tolerance=1e-9,
    )
    assert passed["status"] == "passed"
    assert passed["maximum_absolute_rating_difference"] < 1e-9

    failed = compare_ratings(
        rating_frame(1400.01, 1390.0),
        rating_frame(1400.0, 1390.0),
        tolerance=1e-9,
    )
    assert failed["status"] == "failed"
    assert failed["rating_mismatches"] == 1


def test_rating_comparison_rejects_missing_athlete() -> None:
    report = compare_ratings(
        rating_frame(1400.0, 1390.0, athlete_id="11"),
        rating_frame(1400.0, 1390.0, athlete_id="10"),
        tolerance=1e-9,
    )
    assert report["status"] == "failed"
    assert report["missing_rows"] == 1
    assert report["unexpected_rows"] == 1


def test_parity_output_cannot_enter_accepted_tree(tmp_path: Path) -> None:
    accepted = tmp_path / "accepted"
    with pytest.raises(IBUContractError, match="outside accepted"):
        run_parity(
            candidate_dir=tmp_path / "candidate",
            individual_dir=accepted,
            relay_dir=tmp_path / "relay",
            output_dir=accepted / "shadow",
            engine_path=tmp_path / "elo.py",
        )


def test_history_contract_remains_complete() -> None:
    assert len(HISTORY_FIELDS) == 18
    assert HISTORY_FIELDS[-3:] == ["Leg", "Age", "Exp"]


def _append_engine():
    """Load only actual producer functions, without its filesystem/main runner."""
    import ast,types,logging
    source=Path(__file__).with_name('elo.py')
    nodes=[n for n in ast.parse(source.read_text()).body if isinstance(n,(ast.Import,ast.ImportFrom,ast.FunctionDef))]
    module=types.ModuleType('original_biathlon_functions')
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(source),'exec'),module.__dict__)
    module.logger=logging.getLogger('biathlon-append-tests');module.logger.setLevel(logging.ERROR)
    return module


def _append_history():
    rows=[]
    for race in range(1,5):
        for actor,place in [('10',1),('20',2),('30',3)]:
            rows.append(row(ID=actor,Place=str(place),Date=f'2024-12-{race:02d}',Season='2025',Race=str(race)))
    for actor,place in [('10',2),('20',1)]:
        rows.append(row(ID=actor,Place=str(place),Date='2025-12-01',Season='2026',Race='1'))
    return rows


def _suffix_rows(kind='Individual',places=('1','2')):
    return [row(ID=actor,Place=place,Date='2025-12-02',Season='2026',Race='2',RaceType=kind)
            for actor,place in zip(('10','30'),places)]


def test_append_preserves_prefix_when_full_rebuild_changes_prior_season_k():
    from biathlon_elo_parity import history_frame
    engine=_append_engine();base=history_frame(_append_history());accepted=engine.elo(base)
    combined=history_frame(_append_history()+_suffix_rows());full=engine.elo(combined)
    old=accepted.filter((pl.col('Season')==2026)&(pl.col('Race')==1))
    rebuilt=full.filter((pl.col('Season')==2026)&(pl.col('Race')==1))
    assert old['Elo'].to_list()!=rebuilt['Elo'].to_list()  # Reproduces real batch-K failure.
    result=engine.elo(combined,accepted_prefix=accepted)
    stable=result.filter(pl.col('RaceType')!='Offseason')
    for original in accepted.filter(pl.col('RaceType')!='Offseason').to_dicts():
        actual=stable.filter((pl.col('Season')==original['Season'])&(pl.col('Race')==original['Race'])&(pl.col('ID')==original['ID'])).to_dicts()
        assert actual==[original]
    new=result.filter((pl.col('Season')==2026)&(pl.col('Race')==2)).sort('Place')
    current=old.filter(pl.col('ID')=='10')['Elo'][0]
    prior_snapshot=accepted.filter((pl.col('Season')==2025)&(pl.col('RaceType')=='Offseason')&(pl.col('ID')=='30'))['Elo'][0]
    assert new['Pelo'].to_list()==[current,prior_snapshot]  # Not the provisional 2026 decay.
    k=engine.k_finder(combined.filter(pl.col('Season')==2026),12)
    expected=engine.np.array(new['Pelo'].to_list())+k*(engine.calc_Svec(new['Place'].to_list())-engine.calc_Evec(new['Pelo'].to_list()))
    assert new['Elo'].to_list()==pytest.approx(expected,abs=1e-12)
    assert compare_ratings(result,accepted,tolerance=1e-9,allowed_additive_events={('2025-12-02','Individual'),('2026-05-01','Offseason')})['status']=='passed'


@pytest.mark.parametrize('kind,divisor',[('Individual',1),('Relay',4),('Mixed Relay',4),('Single Mixed Relay',2)])
def test_append_retains_original_race_weight_and_tied_place_formula(kind,divisor):
    from biathlon_elo_parity import history_frame
    engine=_append_engine();accepted=engine.elo(history_frame(_append_history()));frame=history_frame(_append_history()+_suffix_rows(kind,('1','1')))
    result=engine.elo(frame,accepted_prefix=accepted);new=result.filter((pl.col('Season')==2026)&(pl.col('Race')==2)).sort('ID');priors=new['Pelo'].to_list()
    k=engine.k_finder(frame.filter(pl.col('Season')==2026),12)/divisor
    expected=engine.np.array(priors)+k*(engine.calc_Svec([1,1])-engine.calc_Evec(priors))
    assert new['Elo'].to_list()==pytest.approx(expected,abs=1e-12)


def test_append_new_season_uses_existing_offseason_state_and_explicit_newcomer():
    from biathlon_elo_parity import history_frame
    engine=_append_engine();accepted=engine.elo(history_frame(_append_history()));suffix=[row(ID=actor,Place=str(i+1),Date='2026-12-01',Season='2027',Race='1') for i,actor in enumerate(('10','5577'))]
    result=engine.elo(history_frame(_append_history()+suffix),accepted_prefix=accepted);new=result.filter(pl.col('Season')==2027).filter(pl.col('Race')==1).sort('Place')
    old=accepted.filter((pl.col('Season')==2026)&(pl.col('RaceType')=='Offseason')&(pl.col('ID')=='10'))['Elo'][0]
    assert new['ID'].to_list()==['10','5577'];assert new['Pelo'].to_list()==[old,1300.0]
    assert set(result['ID'])=={'10','20','30','5577'}  # No new ID allocation/aliasing.


def test_append_no_new_events_is_idempotent_without_duplicate_suffix():
    from biathlon_elo_parity import history_frame
    engine=_append_engine();frame=history_frame(_append_history());accepted=engine.elo(frame)
    assert engine.elo(frame,accepted_prefix=accepted).equals(accepted)
    frame=history_frame(_append_history()+_suffix_rows());once=engine.elo(frame,accepted_prefix=accepted)
    assert engine.elo(frame,accepted_prefix=once).equals(once)


def test_append_rejects_wrong_membership_partial_fields_and_backdated_order():
    from biathlon_elo_parity import history_frame
    engine=_append_engine();accepted=engine.elo(history_frame(_append_history()))
    damaged=[dict(x) for x in _append_history()];damaged[-1]['Place']='9'
    with pytest.raises(ValueError,match='exact input subset'):engine.elo(history_frame(damaged+_suffix_rows()),accepted_prefix=accepted)
    extra=row(ID='5577',Place='3',Date='2025-12-01',Season='2026',Race='1')
    with pytest.raises(ValueError,match='complete event'):engine.elo(history_frame(_append_history()+[extra]),accepted_prefix=accepted)
    backdated=[dict(x,Date='2025-11-01') for x in _suffix_rows()]
    with pytest.raises(ValueError,match='chronological'):engine.elo(history_frame(_append_history()+backdated),accepted_prefix=accepted)


def test_append_rejects_nonfinite_seed_and_nonchronological_pending_races():
    from biathlon_elo_parity import history_frame
    engine=_append_engine();accepted=engine.elo(history_frame(_append_history()))
    bad=accepted.with_columns(pl.lit(float('nan')).alias('Elo'))
    with pytest.raises(ValueError,match='non-finite'):engine.elo(history_frame(_append_history()+_suffix_rows()),accepted_prefix=bad)
    out_of_order=[dict(x,Race='3',Date='2025-12-01') for x in _suffix_rows()]
    with pytest.raises(ValueError,match='numbering is not chronological'):engine.elo(history_frame(_append_history()+_suffix_rows()+out_of_order),accepted_prefix=accepted)
