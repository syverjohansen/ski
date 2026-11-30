import pytest
from skijump_results_elo_replay import ReplayError, replay_sex
from skijump_results_reconcile import reconcile_classifications
from test_skijump_results_elo_replay import history_row, mapped_row, FIELDS


def bundle():
    baseline = [history_row(ID=i, Skier=f"Jumper {i}", Season=2025) for i in [1, 2, 3]]
    events = [
        history_row(
            ID=i,
            Skier=f"Jumper {i}",
            Season=2026,
            Race=1,
            Date="2025-11-21",
            City="Lillehammer",
            RaceType="Large",
            Event="World Cup",
            Place=i,
        )
        for i in [1, 2, 3]
    ]
    final = [
        mapped_row(
            date="2025-11-21",
            sex="M",
            season=2026,
            event_kind="individual",
            race_type="Large",
            canonical_sex="M",
            canonical_athlete_id=i,
            canonical_name=f"Jumper {i}",
            canonical_nation="Norway",
            place=place,
        )
        for i, place in [(2, 1), (1, 2)]
    ]
    return baseline + events, final


def test_complete_final_replaces_start_order_and_removes_nonfinishers():
    history, final = bundle()
    corrected = reconcile_classifications(history, final, season=2026)
    assert corrected[:3] == history[:3]
    rows = [r for r in corrected if r["Season"] == "2026"]
    assert [(r["ID"], r["Place"]) for r in rows] == [("2", "1"), ("1", "2")]
    rebuilt, _, _ = replay_sex(corrected, [], season=2026, fields=FIELDS)
    race = [r for r in rebuilt if str(r["Season"]) == "2026" and str(r["Race"]) == "1"]
    assert race[0]["Elo"] > race[1]["Elo"]


def test_partial_season_and_duplicate_athletes_block_reconciliation():
    history, final = bundle()
    history.append(
        history_row(
            Season=2026,
            Race=2,
            Date="2025-11-22",
            City="Lillehammer",
            RaceType="Large",
            Event="World Cup",
        )
    )
    with pytest.raises(ReplayError, match="every accepted"):
        reconcile_classifications(history, final, season=2026)
    history, final = bundle()
    with pytest.raises(ReplayError, match="duplicate athlete"):
        reconcile_classifications(history, final + [final[0]], season=2026)


def test_wrong_season_is_rejected():
    history, final = bundle()
    final[0]["season"] = "2027"
    with pytest.raises(ReplayError, match="target-season"):
        reconcile_classifications(history, final, season=2026)
