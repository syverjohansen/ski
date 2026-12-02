"""Self-contained fictional source corpus; never opens accepted histories/policies."""

import copy, csv, gzip, io, json
from collections import Counter
from pathlib import Path
from contextlib import ExitStack, contextmanager
from unittest.mock import patch
from bs4 import BeautifulSoup
from alpine_repair_common import (
    canonical_bytes,
    digest,
    object_hash,
    jsonl_bytes,
    parse_json,
)
from alpine_persisted_repair import history_input, source_code_sha256, event_metadata
from alpine_results_gap import MissingRace
from alpine_results_elo_replay import STREAMS, PREVIOUS_COLUMNS
from alpine_stream_checkpoint import source_record, status, order
from alpine_two_run_results import parse_two_run_results
from test_alpine_persisted_repair import synthetic_inputs, pin, dump
import alpine_reconciliation_constants as constants

CID = "4180"
PROFILE = "245736"
CODE = "715185"
SOURCEPATH = "elo/python/alpine/polars/excel365/ladies_chrono.csv"
PRIORITY = [
    "README.md",
    "accepted-presence.json",
    "build.log",
    "build_priority.py",
    "current-scope-comparison.json",
    "direct-native-proof.json",
    "exact-event-uniqueness.json",
    "input-references.json",
    "profile-event-bridges.json",
    "proposal.json",
    "receipt-recovery.json",
    "validation.json",
    "validation.log",
    "verify_priority.py",
]
BASE_PAYLOADS = [
    "README.md",
    "representation-proposal.json",
    "stream-evidence.json",
    "active-blank-cells.csv",
    "source-pins.json",
    "tests.py",
    "tests.log",
    "validation.json",
    "guard.py",
    "guard.log",
    "other.json",
    "counts.json",
    "receipt.json",
    "notes.md",
    "fixture.py",
]


def html_bio():
    return b'<html><h1>Fictional COMPETITOR</h1><span class="country__name-short">BIH</span><li id="FIS Code"><span class="profile-info__value">715185</span></li><li id="Gender"><span class="profile-info__value">Female</span></li><li id="Birthdate"><span class="profile-info__value">14-05-2003</span><span class="profile-info__value">2003</span></li></html>'


def profile_html(events):
    text = html_bio().decode().replace("</html>", "")
    for rid, day, city, dist, place in events:
        d = "-".join(reversed(day.split("-")))
        text += f'<a class="table-row" href="https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&amp;competitorid={PROFILE}&amp;raceid={rid}"><div class="g-xs-4 g-sm-4 g-md-4 g-lg-4 justify-left">{d}</div><div class="g-md g-lg justify-left hidden-sm-down">{city}</div><div class="g-md-3 g-lg-3 justify-left hidden-sm-down">{dist}</div><div class="g-xs-24 g-sm g-md g-lg justify-right">{place}</div></a>'
    return (text + "</html>").encode()


def native_html():
    cells = [
        "32",
        "79",
        CODE,
        "Fictional COMPETITOR",
        "2003",
        "BIH",
        "1:16.12",
        "1:14.79",
        "2:30.91",
        "+32.91",
        "203.60",
    ]
    head = "Rank Bib FIS code Athlete Year Nation Run 1 Run 2 Tot. Time Diff. Time FIS Points"
    text = (
        '<html><select id="raceid"><option selected value="122898">15.02.2025 - Women\'s Slalom | WSC</option></select><div class="event-header__kind">Women\'s Slalom</div><div class="event-header__date"><span data-date="2025-02-15"></span></div><div class="table__head">'
        + head
        + '</div><div id="events-info-results"><a class="table-row" href="https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=al&amp;competitorid=245736"><div class="g-row justify-sb">'
        + "".join("<div>" + x + "</div>" for x in cells)
        + "</div></a></div></html>"
    )
    return text.encode(), cells, head


def csv_write(path, fields, rows):
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, lineterminator="\r\n")
        w.writeheader()
        w.writerows(rows)
    return pin(path)


def metadata(path):
    result = []
    with path.open(newline="") as f:
        r = csv.DictReader(f)
        r.fieldnames
        last = r.line_num
        for row in r:
            start = last + 1
            last = r.line_num
            if row["ID"] == CID:
                result.append(
                    {
                        "csv_line": start,
                        "full_row_sha256": object_hash(row),
                        **{
                            k: row[k]
                            for k in [
                                "ID",
                                "Sex",
                                "Skier",
                                "Nation",
                                "Birthday",
                                "Date",
                                "Season",
                                "Race",
                                "Distance",
                                "Place",
                                "Event",
                                "City",
                                "Country",
                            ]
                        },
                    }
                )
    return result


def fixture(root):
    root = root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    plan, path, out = synthetic_inputs(root)
    out = root.parent / (root.name + "-candidate-output")
    plan["candidate_output_root"] = str(out)
    inputs = path.parent
    # All primary rows/ratings here originated in synthetic_inputs, never a real CSV.
    lp = Path(plan["histories"]["L"]["path"])
    with lp.open(newline="") as f:
        rd = csv.DictReader(f)
        fields = rd.fieldnames
        rows = list(rd)
    for extra in ("MS", "Technique"):
        if extra not in fields:
            fields.append(extra)
    for original_row in rows:
        original_row.setdefault("MS", "0")
        original_row.setdefault("Technique", "N/A")
    template = next(r for r in rows if r["ID"] == "4" and r["Season"] == "2026")
    rows = [r for r in rows if r["ID"] != "4"]
    events = [
        ("104444", "2021-02-18", "Cortina d'Ampezzo", "Giant Slalom", "44"),
        ("104635", "2021-03-09", "Bansko", "Giant Slalom", "35"),
        ("104637", "2021-03-10", "Bansko", "Slalom", "32"),
        ("122898", "2025-02-15", "Saalbach-Hinterglemm", "Slalom", "32"),
    ]
    subject = []
    for n, (_, day, city, dist, place) in enumerate(events, 1):
        r = dict(
            template,
            ID=CID,
            Skier="Fictional Competitor Stored",
            Nation="FICTIONAL",
            Birthday="2003-01-01",
            Date=day,
            City=city,
            Distance=dist,
            Place=place,
            Season=day[:4],
            Race=str(n),
            Exp=str(n),
            Event="WSC",
        )
        for stream in ("Downhill_Elo", "Super G_Elo", "Combined_Elo", "Speed_Elo"):
            r[stream] = r[PREVIOUS_COLUMNS[stream]] = ""
        subject.append(r)
    subject.append(
        dict(
            subject[-1],
            Date="2025-05-01",
            Season="2025",
            Race="0",
            Event="Offseason",
            City="Summer",
            Country="Break",
            Distance="0",
            Place="0",
        )
    )
    rows = subject + rows
    plan["histories"]["L"] = csv_write(lp, fields, rows)
    # Make all base fields mixed, as the accepted old stream fixture does.
    for sex in ("M", "L"):
        p = Path(plan["histories"][sex]["path"])
        with p.open(newline="") as f:
            rd = csv.DictReader(f)
            fs = rd.fieldnames
            rs = list(rd)
        for r in rs:
            if r["Season"] != "2027":
                for st in ("Downhill_Elo", "Combined_Elo"):
                    r[st] = r[PREVIOUS_COLUMNS[st]] = ""
        plan["histories"][sex] = csv_write(p, fs, rs)
    # Change ONLY the fictional current L terminal's native identity, never status.
    spec = next(e for e in plan["events"] if e["event"]["sex"] == "L")
    body_path = Path(spec["official_body"]["path"])
    soup = BeautifulSoup(body_path.read_bytes(), "html.parser")
    for r in soup.select("a.table-row[href]"):
        if "competitorid=904" in r["href"]:
            r["href"] = r["href"].replace("competitorid=904", "competitorid=" + PROFILE)
            cells = r.select_one(".g-row.justify-sb").find_all("div", recursive=False)
            cells[2].string = CODE
            r.select_one(".athlete-name").string = "Fictional COMPETITOR"
    body_path.write_bytes(str(soup).encode())
    spec["official_body"] = pin(body_path)
    candidate = parse_json(Path(spec["candidate"]["path"]).read_bytes())
    gap = MissingRace(**spec["event"])
    view = parse_two_run_results(body_path.read_bytes(), gap)
    for n, r in enumerate(view["observations"], 1):
        r["canonical_athlete_id"] = (
            None if r["fis_competitor_id"] == PROFILE else str(n)
        )
        r["canonical_resolution"] = "fictional"
    candidate.update(
        source_sha256=digest(body_path.read_bytes()),
        observations=view["observations"],
        classified_performance=view["classified_performance"],
    )
    spec["candidate"] = dump(Path(spec["candidate"]["path"]), candidate)
    histories = {s: history_input(plan["histories"][s], inputs, s) for s in ("M", "L")}
    obs = []
    base_bindings = []
    for e in plan["events"]:
        c = parse_json(Path(e["candidate"]["path"]).read_bytes())
        ev = event_metadata(MissingRace(**e["event"]))
        for r in c["observations"]:
            rr = {**r, **ev, "source_sha256": c["source_sha256"]}
            if r["fis_competitor_id"] == PROFILE:
                rr["canonical_athlete_id"] = CID
            obs.append(rr)
            if r.get("canonical_athlete_id"):
                base_bindings.append(
                    {
                        "sex": ev["sex"],
                        "source_namespace": "FIS:AL",
                        "fis_competitor_id": r["fis_competitor_id"],
                        "fis_code": r["fis_code"],
                        "canonical_athlete_id": r["canonical_athlete_id"],
                        "authority": "pinned_previously_reviewed_candidate_base",
                    }
                )
    primary = []
    records = []
    pcs = []
    extension = None
    newpc = None
    references = []
    base_refs = []
    total_prefix = 0
    for sex, h in histories.items():
        sp = f"elo/python/alpine/polars/excel365/{'men' if sex == 'M' else 'ladies'}_chrono.csv"
        primary.append({"sex": sex, "path": sp, "sha256": h["sha256"]})
        for cid in ("1", "2", "3", "4") if sex == "M" else ("1", "2", "3", CID):
            rs = [r for r in h["prefix"] if r["row"]["ID"] == cid]
            total_prefix += len(rs)
            selected = max(rs, key=lambda r: (order(r), r["line"]))
            row = selected["row"]
            roll = row["Event"] == "Offseason" and row["Season"] == "2026"
            transform = (
                "delayed_previous_season_offseason_from_Pelo_once"
                if roll
                else "identity_from_latest_Elo"
            )
            own = [
                r
                for r in obs
                if (r["sex"], r["canonical_athlete_id"]) == (sex, cid)
                and r["elo_eligible"]
            ]
            cells = []
            pc = []
            for st, disciplines in STREAMS.items():
                col = PREVIOUS_COLUMNS[st] if roll else st
                raw = row[col]
                kind = status(raw)
                older = [r for r in rs if order(r) < order(selected)]
                part = [
                    r
                    for r in rs
                    if r["row"]["Event"] != "Offseason"
                    and (disciplines is None or r["row"]["Distance"] in disciplines)
                ]
                last = max(part, key=lambda r: (order(r), r["line"]), default=None)
                c = {
                    "stream": st,
                    "selected_cell": source_record(selected, "fictional", sp, col),
                    "earlier_finite_same_column_count": sum(
                        status(r["row"][col]) == "finite" for r in older
                    ),
                    "earlier_finite_either_column_count": sum(
                        status(r["row"][x]) == "finite"
                        for r in older
                        for x in (st, PREVIOUS_COLUMNS[st])
                    ),
                    "accepted_stream_participation_rows": len(part),
                    "latest_accepted_stream_participation": source_record(
                        last, "fictional", sp
                    )
                    if last
                    else None,
                    "never_observed_stream_participation_in_primary_prefix": not part,
                }
                if cid == CID:
                    c["selected_cell"].pop("raw_value")
                    c["selected_cell"]["raw_value_sha256"] = digest(raw.encode())
                    c["selected_cell_encoding"] = "source_text_sha256_no_value/v1"
                    c["malformed_or_nonfinite_prefix_cells"] = 0
                cells.append(c)
                pc.append(
                    {
                        "stream": st,
                        "source_column": col,
                        "source_row_sha256": object_hash(row),
                        "source_cell_evidence_sha256": object_hash(c),
                        "approved_origin_tag": "observed_accepted_finite_cell"
                        if kind == "finite"
                        else "declared_legacy_blank_BASE",
                        "actual_value_or_state_generated": False,
                    }
                )
            ev = {
                "sex": sex,
                "canonical_athlete_id": cid,
                "selected_row": source_record(selected, "fictional", sp),
                "selected_row_identical_order_count": 1,
                "legacy_rollover_branch": roll,
                "own_scope_occurrences": [
                    {
                        k: r[k]
                        for k in (
                            "source_event_id",
                            "date",
                            "discipline",
                            "source_sha256",
                        )
                    }
                    for r in own
                ],
                "cells": cells,
            }
            if cid == CID:
                ev.update(
                    accepted_prefix_rows=len(rs),
                    selected_raw_record_sha256=selected["sha256"],
                    source_experience_status={
                        "integer_nonnegative": True,
                        "source_text_sha256": digest(row["Exp"].encode()),
                    },
                    state_generated=False,
                    evidence_encoding="source_text_sha256_no_value/v1",
                )
            p = {
                "sex": sex,
                "canonical_athlete_id": cid,
                "selected_row": ev["selected_row"],
                "identity_evidence_record_sha256": object_hash(ev),
                "transform": transform,
                "cells": pc,
                "preserve_original_experience_and_identity_metadata": True,
            }
            refs = [
                {
                    "sex": sex,
                    "canonical_athlete_id": cid,
                    "stream": c["stream"],
                    "source_reference": c["latest_accepted_stream_participation"],
                    "root_identity_record_sha256": object_hash(ev),
                    "root_cell_sha256": object_hash(c),
                }
                for c in cells
            ]
            references += refs
            if cid == CID:
                extension = ev
                newpc = p
            else:
                records.append(ev)
                pcs.append(p)
                base_refs += refs
    proof = root / "base"
    proof.mkdir()
    base_files = {}
    for n in BASE_PAYLOADS:
        p = proof / n
        p.write_bytes(
            b"{}\n"
            if n.endswith(".json")
            else b"Fictional opaque provenance; never executed\n"
        )
    er = dump(
        proof / "stream-evidence.json",
        {"source_revision": "fictional", "records": records},
    )
    pr = dump(
        proof / "representation-proposal.json",
        {"scope": {"accepted_revision": "fictional"}},
    )
    sp = dump(
        proof / "source-pins.json",
        {
            "revision": "fictional",
            "primary_files": primary,
            "sources": [
                {
                    "path": "elo/python/alpine/polars/alpine_results_elo_replay.py",
                    "sha256": digest(
                        Path(__file__)
                        .with_name("alpine_results_elo_replay.py")
                        .read_bytes()
                    ),
                }
            ],
        },
    )
    mr = dump(
        proof / "manifest.json", {n: pin(proof / n)["sha256"] for n in BASE_PAYLOADS}
    )
    report = proof / "review.md"
    report.write_text("Fictional external review\n")
    rr = pin(report)
    base_counts = Counter(
        "finite"
        if c["approved_origin_tag"] == "observed_accepted_finite_cell"
        else "blank"
        for p in pcs
        for c in p["cells"]
    )
    branches = Counter(p["transform"] for p in pcs)
    oldS = {
        "schema_id": "nordicnumbers.root-alpine-stream-checkpoint-policy/v1",
        "issuer": "root",
        "status": "approved_for_reviewed_implementation_only",
        "issued_at": "2026-12-02T00:00:00Z",
        "accepted_revision": "fictional",
        "evidence_sha256": er["sha256"],
        "proposal_sha256": pr["sha256"],
        "E_report_sha256": rr["sha256"],
        "real_checkpoint_vectors_generated": False,
        "real_rating_initialization_or_replay_authorized": False,
        "production_activation_authorized": False,
        "records": pcs,
        "counts": dict(base_counts),
    }
    oldSr = dump(proof / "policy.json", oldS)
    base_spec = {
        "policy": oldSr,
        "evidence": er,
        "proposal": pr,
        "source_pins": sp,
        "evidence_manifest": mr,
        "policy_review": rr,
        "authority_as_of": oldS["issued_at"],
        "expected_identities": 7,
        "expected_counts": dict(base_counts),
        "expected_branches": dict(branches),
    }
    sel = root / "selection"
    sel.mkdir()
    oldC = dump(sel / "old-scope.json", {})
    diag = dump(
        sel / "diagnostic.json",
        {
            "records": [
                {
                    "sex": r["sex"],
                    "canonical_athlete_id": r["canonical_athlete_id"],
                    "stream": r["stream"],
                    "root17f_bound_reference": r["source_reference"],
                    "root17f_bound_identity_record_sha256": r[
                        "root_identity_record_sha256"
                    ],
                    "root17f_bound_cell_sha256": r["root_cell_sha256"],
                }
                for r in base_refs
            ]
        },
    )
    deps = {
        "complete_scope_policy": oldC,
        "root_stream_policy": oldSr,
        "complete_stream_diagnostic": diag,
        "evidence_manifest": dump(sel / "manifest.json", {}),
        "personal_evidence_review": dump(sel / "review.json", {}),
        "tie_evidence": dump(sel / "ties.json", {"all_repeated_order_groups": []}),
    }
    oldT = {
        "schema_id": "nordicnumbers.alpine-scoped-checkpoint-selection-authority/v1",
        "issuer": "root",
        "status": "ADOPTED_FOR_REVIEWED_IMPLEMENTATION_ONLY",
        "execution_released": False,
        "state_vectors_or_rating_math_authorized": False,
        "real_retry_or_cap_change_authorized": False,
        "primary_inputs": primary,
        "selected_primary_identities": 7,
        "expected_complete_scoped_prefix_rows": total_prefix
        - sum(1 for _ in histories["L"]["prefix"].for_id(CID))
        if hasattr(histories["L"]["prefix"], "for_id")
        else total_prefix - 5,
        "expected_group_count": 0,
        "expected_stream_reference_count": 56,
        "exact_authorized_superseded_tie_groups": [],
        "stream_reference_authority": base_refs,
        **deps,
    }
    oldTr = dump(sel / "old-policy.json", oldT)
    # Exact24 raw witness corpus, all names/ratings are fictional despite stable source labels.
    rawdir = root / "witnesses"
    rawdir.mkdir()
    bio = html_bio()
    bodies = {
        PROFILE + ".html.gz": bio,
        PROFILE + "-2021-results.html.gz": profile_html(events[:3]),
        PROFILE + "-2025-results.html.gz": profile_html([events[-1]]),
    }
    body_refs = {}
    for name, body in bodies.items():
        p = rawdir / name
        p.write_bytes(gzip.compress(body, mtime=0))
        body_refs[name] = {"path": p, "body": body}
    native, cells, head = native_html()
    nativepath = rawdir / "FIS-122898.html"
    nativepath.write_bytes(native)
    refcsv = rawdir / "all_ladies_scrape.csv"
    csv_write(refcsv, fields, subject[:-1])
    presence_rows = {
        SOURCEPATH: metadata(lp),
        "elo/python/alpine/polars/excel365/all_ladies_scrape.csv": metadata(refcsv),
    }
    bridge_defs = []
    for rid, day, city, dist, place in events[:3]:
        for sourcepath, rs in presence_rows.items():
            matches = [
                r
                for r in rs
                if (r["Date"], r["City"], r["Distance"], r["Place"])
                == (day, city, dist, place)
            ]
            for row in matches:
                bridge_defs.append(
                    {
                        "official_profile_event": {
                            "source_event_id": rid,
                            "requested_season": 2021,
                            "body_file": PROFILE + "-2021-results.html.gz",
                            "url": f"https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid={rid}",
                            "incompatible_with_declared_date": False,
                            "Date": day,
                            "City": city,
                            "Distance": dist,
                            "Place_display": place,
                            "positive_profile_place": True,
                            "body_sha256": digest(
                                bodies[PROFILE + "-2021-results.html.gz"]
                            ),
                        },
                        "accepted_source_path": sourcepath,
                        "accepted_csv_line": row["csv_line"],
                        "accepted_full_row_sha256": row["full_row_sha256"],
                        "accepted_ID": CID,
                        "accepted_name": row["Skier"],
                        "accepted_nation": row["Nation"],
                        "accepted_Birthday": row["Birthday"],
                        "accepted_event": row["Event"],
                        "no_rating_values_extracted": True,
                    }
                )
    direct_row = next(r for r in presence_rows[SOURCEPATH] if r["Date"] == "2025-02-15")
    accepted = {
        k: direct_row[k]
        for k in [
            "ID",
            "Skier",
            "Nation",
            "Place",
            "Date",
            "Race",
            "Season",
            "City",
            "Country",
            "Sex",
            "Distance",
            "Event",
        ]
    }
    accepted["accepted_source_row"] = direct_row["csv_line"]
    sem = {
        "schema_id": "nordicnumbers.alpine-reconciliation-witness-obligations/v1",
        "source_identity": {
            "namespace": "FIS:AL",
            "sex": "L",
            "competitor_id": PROFILE,
            "fis_code": CODE,
            "canonical_id": CID,
        },
        "required_profile_bridges": bridge_defs,
        "distinct_profile_event_count": 3,
        "required_native_final": {
            "source_event_id": "122898",
            "source_url": "https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=122898",
            "raw_final_path": nativepath.name,
            "literal_athlete_href": "https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=al&competitorid=245736",
            "source_html_sha256": digest(native),
            "registered_event_date": "2025-02-15",
            "registered_discipline": "Slalom",
            "literal_cells": cells,
            "literal_header": head,
            "scope_native_observation": {
                "event_id": "122898",
                "sex": "L",
                "official_place": 32,
                "result_status": "FINISHED",
                "run1_status": "COMPLETE",
                "run2_status": "COMPLETE",
                "run1_time": "1:16.12",
                "run2_time": "1:14.79",
                "total_time": "2:30.91",
                "run1_time_source": "official_final",
                "fis_competitor_id": PROFILE,
                "fis_code": CODE,
                "name": "Fictional COMPETITOR",
                "nation": "BIH",
                "elo_eligible": True,
                "placing_points_eligible": True,
                "elo_order": 32,
                "elo_group": 1,
            },
            "accepted_stored_row": accepted,
            "accepted_row_full_sha256": direct_row["full_row_sha256"],
            "physical_venue_alias_adopted": False,
            "incompatible_sources_bypassed": False,
        },
    }
    semantic_blob = canonical_bytes(sem) + b"\n"
    semantic_file = root / "semantic.json"
    semantic_file.write_bytes(semantic_blob)
    receipts = {}
    recover = []
    for season in (2021, 2025):
        name = PROFILE + "-" + str(season) + "-results.html.gz"
        url = f"https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=AL&competitorid={PROFILE}&type=result&seasoncode={season}&limit=50"
        p = rawdir / (PROFILE + "-" + str(season) + "-results.receipt.json")
        r = dump(
            p, {"status": 200, "error_type": "ValueError", "url": url, "final_url": url}
        )
        receipts[p.name] = p
        recover.append(
            {
                "requested_season": season,
                "original_attempt_receipt": p.name,
                "bytes": len(bodies[name]),
                "body_file": name,
                "original_network_status": 200,
                "capture_status": "retained_HTTP200_body_recovered_binding_only",
                "url": url,
                "final_url": url,
                "no_network_retry": True,
                "original_local_envelope_status": "failed_ValueError_after_body_save",
                "original_attempt_receipt_sha256": r["sha256"],
                "sha256": digest(bodies[name]),
                "compressed_sha256": pin(body_refs[name]["path"])["sha256"],
            }
        )
    bp = rawdir / (PROFILE + ".receipt.json")
    dump(
        bp,
        {
            "status": 200,
            "fis_competitor_id": PROFILE,
            "url": f"https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=AL&competitorid={PROFILE}&type=biog",
            "final_url": f"https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=AL&competitorid={PROFILE}&type=biog",
            "sha256": digest(bio),
            "compressed_sha256": pin(body_refs[PROFILE + ".html.gz"]["path"])["sha256"],
        },
    )
    receipts[bp.name] = bp
    priority = root / "priority"
    priority.mkdir()
    for name in PRIORITY:
        (priority / name).write_bytes(
            b"{}\n"
            if name.endswith(".json")
            else b"Fictional proof provenance, never executed\n"
        )
    dump(
        priority / "proposal.json",
        {
            "schema_id": "nordicnumbers.alpine-nikolina-identity-priority/v1",
            "status": "unadopted_identity_evidence_for_personal_review",
            "source_identity": {
                "sex": "L",
                "namespace": "FIS:AL",
                "fis_competitor_id": PROFILE,
                "fis_code": CODE,
                "official_full_DOB": "2003-05-14",
                "official_name": "Fictional COMPETITOR",
                "official_nation": "BIH",
            },
            "proposed_existing_canonical_id": CID,
            "metadata_flags": ["Fictional accepted DOB/name conflicts preserved"],
            "new_ID_allocation": False,
            "identity_adopted": False,
            "prior_state_adopted": False,
            "state_values_extracted": False,
            "replay_or_rating_math": False,
            "current_candidate_mutated": False,
        },
    )
    dump(
        priority / "accepted-presence.json",
        {
            "catalog_identity_records": [
                {
                    "source_path": p,
                    "rows": rs,
                    "row_count": len(rs),
                    "first_date": min(r["Date"] for r in rs),
                    "last_date": max(r["Date"] for r in rs),
                    "birthdays": sorted({r["Birthday"] for r in rs}),
                }
                for p, rs in presence_rows.items()
            ]
        },
    )
    dump(priority / "receipt-recovery.json", recover)
    dump(
        priority / "profile-event-bridges.json",
        {
            "exact_date_city_discipline_positive_profile_place_matches": bridge_defs,
            "distinct_matched_dates": 3,
        },
    )
    dump(priority / "direct-native-proof.json", sem["required_native_final"])
    manifest_raw = dump(
        priority / "SHA256SUMS.json", {n: pin(priority / n)["sha256"] for n in PRIORITY}
    )
    raw_sources = {
        "priority_evidence_manifest": priority / "SHA256SUMS.json",
        **{"priority_payload:" + n: priority / n for n in PRIORITY},
        **{"raw_official_body:" + n: rec["path"] for n, rec in body_refs.items()},
        "raw_official_body:FIS-122898.html": nativepath,
        **{"original_acquisition_receipt:" + n: p for n, p in receipts.items()},
        "existing_ladies_primary": lp,
        "existing_ladies_archive": refcsv,
    }
    Wrecords = []
    for role, p in raw_sources.items():
        raw = p.read_bytes()
        body = gzip.decompress(raw) if p.suffix == ".gz" else raw
        Wrecords.append(
            {
                "role": role,
                "filename": p.name,
                "sha256": digest(raw),
                "bytes": len(raw),
                "codec": "gzip" if p.suffix == ".gz" else "identity",
                "encoding": "utf-8-sig" if p.suffix == ".csv" else "utf-8",
                "media_type": "text/csv"
                if p.suffix == ".csv"
                else "text/html"
                if role.startswith("raw_official_body")
                else "application/json"
                if p.suffix == ".json"
                else "text/plain",
                "decoded_bytes": len(body),
                "decoded_sha256": digest(body),
                "compressed_limit": max(len(raw), 1048576),
                "decoded_limit": max(len(body), 4194304),
                "relative_origin": p.name,
                "media_type_applies_to": "decoded_bytes",
            }
        )
    W = {
        "schema_id": "nordicnumbers.alpine-reconciliation-witness-transport/v1",
        "witness_count": 24,
        "witnesses": Wrecords,
        "exact_roles": sorted(raw_sources),
        "semantic_obligations_sha256": digest(semantic_blob),
    }
    wr = dump(root / "witness-index.json", W)
    # Build acyclic v2 policy tuple and hash-only extension.
    keys = [
        {"sex": s, "canonical_athlete_id": cid}
        for s, cid in sorted(
            {(r["sex"], r["canonical_athlete_id"]) for r in obs if r["elo_eligible"]}
        )
    ]
    field = [
        {
            "event_id": r["event_id"],
            "sex": r["sex"],
            "canonical_athlete_id": r["canonical_athlete_id"],
        }
        for r in obs
        if r["elo_eligible"]
    ]
    kh = object_hash(keys)
    fh = object_hash(
        sorted(
            field, key=lambda r: (r["event_id"], r["sex"], r["canonical_athlete_id"])
        )
    )
    root_decision = dump(
        root / "identity-root.json",
        {
            "canonical_id": CID,
            "source_identity": {
                "namespace": "FIS:AL",
                "sex": "L",
                "fis_competitor_id": PROFILE,
                "fis_code": CODE,
            },
        },
    )
    ed = dump(
        root / "identity-decisions.json", {"recommended_existing_canonical_id": CID}
    )
    e_report = root / "identity-review.md"
    e_report.write_text("Fictional review")
    eroot = root / "identity-root-review.md"
    eroot.write_text("Fictional review")
    extrefs = [r for r in references if r["canonical_athlete_id"] == CID]
    M = {
        "schema_id": "nordicnumbers.alpine-existing-primary-reconciliation-metadata/v1",
        "stream_evidence_extension": extension,
        "stream_reference_extension": extrefs,
        "accepted_primary_sha256": plan["histories"]["L"]["sha256"],
        "selected_raw_record_sha256": extension["selected_raw_record_sha256"],
        "complete_keyset_metadata_sha256": kh,
        "complete_eligible_field_sha256": fh,
    }
    mr2 = dump(root / "metadata.json", M)
    R = {
        "schema_id": "nordicnumbers.alpine-existing-identity-reconciliation-authority/v1",
        "issuer": "root",
        "role": "reviewed_existing_primary_identity_reconciliation",
        "status": "approved_for_reviewed_implementation_only",
        "source_identity": {
            "source_namespace": "FIS:AL",
            "sex": "L",
            "fis_competitor_id": PROFILE,
            "fis_code": CODE,
        },
        "canonical_athlete_id": CID,
        "root_identity_decision": root_decision,
        "metadata_sha256": mr2["sha256"],
        "witness_transport_sha256": wr["sha256"],
        "witness_semantic_obligations_sha256": digest(semantic_blob),
        "evidence_manifest_sha256": manifest_raw["sha256"],
        "preserve_accepted_metadata": True,
        "prior_state_authority_separate": True,
        "N1_P1_reuse_authorized": False,
        "global_alias_or_catalog_write_authorized": False,
        "mandatory_selector_with_new_stream_authority": True,
        "state_or_replay_execution_authorized": False,
        "production_registration_or_publication_authorized": False,
        "source_primary_sha256": plan["histories"]["L"]["sha256"],
        "selected_source_row": extension["selected_row"],
        "own_first_eligible_event": {
            k: next(r for r in obs if r["fis_competitor_id"] == PROFILE)[k]
            for k in (
                "event_id",
                "source_namespace",
                "source_event_id",
                "stage",
                "sex",
                "date",
                "season",
                "race",
                "discipline",
            )
        },
        "complete_canonical_keys_sha256": kh,
        "complete_eligible_field_sha256": fh,
        "witness_validation_limits": {
            "exact_roles": 24,
            "stored_aggregate_cap_bytes": 67108864,
            "decoded_aggregate_cap_bytes": 75497472,
            "parent_wall_seconds": 120,
            "threads": 1,
            "retry": False,
            "network": False,
        },
    }
    Rr = dump(root / "implementation-policy.json", R)
    counts = Counter(
        "finite"
        if c["approved_origin_tag"] == "observed_accepted_finite_cell"
        else "blank"
        for p in [*pcs, newpc]
        for c in p["cells"]
    )
    branches[newpc["transform"]] += 1
    S = {
        **oldS,
        "schema_id": "nordicnumbers.root-alpine-stream-checkpoint-policy/v2",
        "identity_reconciliation_policy": Rr,
        "extension_evidence_sha256": mr2["sha256"],
        "extension_evidence": mr2,
        "base_authority_spec": base_spec,
        "base_stream_policy": oldSr,
        "base_evidence": er,
        "records": [*pcs, newpc],
        "counts": dict(counts),
        "proposal_sha256": mr2["sha256"],
    }
    Sr = dump(root / "stream-policy.json", S)
    C = {
        "schema_id": "nordicnumbers.root-alpine-repair-checkpoint-scope/v2",
        "issuer": "root",
        "status": "approved_for_reviewed_implementation_only",
        "real_checkpoint_or_replay_execution_authorized": False,
        "required_existing_checkpoint_keys": keys,
        "archive_initialization_keys": [],
        "newcomer_initialization_keys": [],
        "expected_eligible_rows": 8,
        "expected_unique_keys": 8,
        "complete_canonical_keys_sha256": kh,
        "complete_eligible_field_sha256": fh,
        "authorities": {
            "existing_checkpoint_policy_sha256": Sr["sha256"],
            "archive_prior_policy_sha256": None,
            "sole_newcomer_policy_sha256": None,
            "identity_reconciliation_policy_sha256": Rr["sha256"],
        },
    }
    Cr = dump(root / "scope-policy.json", C)
    T = {
        **oldT,
        "schema_id": "nordicnumbers.alpine-scoped-checkpoint-selection-authority/v2",
        "root_stream_policy": Sr,
        "complete_scope_policy": Cr,
        "identity_reconciliation_policy": Rr,
        "identity_reconciliation_metadata": mr2,
        "base_selection_policy": oldTr,
        "selected_primary_identities": 8,
        "expected_complete_scoped_prefix_rows": total_prefix,
        "expected_stream_reference_count": 64,
        "stream_reference_authority": sorted(
            references, key=lambda r: (r["sex"], r["canonical_athlete_id"], r["stream"])
        ),
    }
    Tr = dump(root / "selector-policy.json", T)
    rolemap = {
        "identity_reconciliation_policy": Rr,
        "identity_reconciliation_root_decision": root_decision,
        "identity_reconciliation_evidence_manifest": wr,
        "identity_reconciliation_personal_decisions": ed,
        "identity_reconciliation_personal_review": pin(e_report),
        "identity_reconciliation_root_personal_review": pin(eroot),
        "identity_reconciliation_metadata": mr2,
    }
    # Same finite role machinery, scaled to this fictional proof manifest.
    control_sources = {
        **{role: Path(ref["path"]) for role, ref in rolemap.items()},
        "expanded_stream_policy": Path(Sr["path"]),
        "complete_scope_policy": Path(Cr["path"]),
        "checkpoint_selection_policy": Path(Tr["path"]),
        "embedded_semantic_control": semantic_file,
        "base_selector_policy": Path(oldTr["path"]),
    }
    for name in (
        "policy",
        "evidence",
        "evidence_manifest",
        "policy_review",
        "proposal",
        "source_pins",
    ):
        control_sources["base_stream_control:" + name] = Path(base_spec[name]["path"])
    for name in BASE_PAYLOADS:
        control_sources["base_stream_payload:" + name] = proof / name
    for name, pinref in deps.items():
        control_sources["base_selector_control:" + name] = Path(pinref["path"])
    dummy = root / "contract-review.md"
    dummy.write_text("Fictional")
    control_sources["extension_impact_personal_review"] = dummy
    control_sources["consumer_contract_personal_review"] = dummy
    inventory = {
        "schema_id": "nordicnumbers.alpine-reconciliation-control-closure/v1",
        "status": "FICTIONAL_TEST_ONLY",
        "exact_roles": sorted(control_sources),
        "controls": {
            role: {
                "filename": p.name,
                "bytes": p.stat().st_size,
                "sha256": pin(p)["sha256"],
                "encoding": "utf-8",
                "media_type": "application/json"
                if p.suffix == ".json"
                else "text/plain",
                "source_reference_unchanged": pin(p),
                "max_bytes": p.stat().st_size,
            }
            for role, p in control_sources.items()
        },
        "bounded_controls": {
            "aggregate_cap_bytes": 33554432,
            "roles": len(control_sources),
            "summed_role_bytes": sum(
                p.stat().st_size for p in control_sources.values()
            ),
        },
    }
    inventory_blob = canonical_bytes(inventory) + b"\n"
    roles_blob = canonical_bytes({"roles": rolemap}) + b"\n"
    contract = {
        "identity_implementation_policy": Rr,
        "expanded_stream_policy": Sr,
        "complete_scope_policy": Cr,
        "checkpoint_selection_policy": Tr,
        "reconciliation_metadata": mr2,
        "authority_control_inventory": {"sha256": digest(inventory_blob)},
        "bundle_logical_role_map": {"sha256": digest(roles_blob)},
        "witness_semantic_obligations": {"sha256": digest(semantic_blob)},
    }
    contract_blob = canonical_bytes(contract) + b"\n"
    adoption = {
        "issuer": "root",
        "decision": "adopt_exact_E_reviewed_Nikolina_reconciliation_contract_for_focused_source_implementation_only",
        "body_changes_authorized": False,
        "execution_release_issued": False,
        "contract": {"sha256": digest(contract_blob)},
        "adopted_byte_subjects": dict(
            zip(("R", "S", "C", "T", "M"), (Rr, Sr, Cr, Tr, mr2))
        ),
    }
    blobs = {
        "adoption": canonical_bytes(adoption) + b"\n",
        "contract": contract_blob,
        "controls": inventory_blob,
        "role_map": roles_blob,
        "semantic": semantic_blob,
    }
    shapes = {
        role: sorted(parse_json(p.read_bytes()))
        for role, p in control_sources.items()
        if p.suffix == ".json"
        and (
            role.startswith("identity_reconciliation_")
            or role
            in (
                "expanded_stream_policy",
                "complete_scope_policy",
                "checkpoint_selection_policy",
            )
        )
    }
    specs = {
        "controls": {
            role: {"kind": "FILE", "path": str(p)}
            for role, p in control_sources.items()
            if role != "embedded_semantic_control"
        },
        "witnesses": {
            role: {"kind": "FILE", "path": str(p)} for role, p in raw_sources.items()
        },
    }
    plan["identity_reconciliation"] = specs
    plan["stream_checkpoint"] = {
        **base_spec,
        "policy": Sr,
        "proposal": mr2,
        "authority_as_of": S["issued_at"],
        "expected_identities": 8,
        "expected_counts": dict(counts),
        "expected_branches": dict(branches),
    }
    plan["checkpoint_selection"] = Tr
    plan["checkpoint_scope_policy"] = Cr
    expected_binding = {
        "sex": "L",
        "source_namespace": "FIS:AL",
        "fis_competitor_id": PROFILE,
        "fis_code": CODE,
        "canonical_athlete_id": CID,
        "authority": Rr["sha256"],
        "decision_sha256": root_decision["sha256"],
        "official_profile_sha256": digest(bio),
        "prior_rating_state_inferred": False,
    }
    ids = sorted(
        [*base_bindings, expected_binding],
        key=lambda b: (b["sex"], b["fis_competitor_id"]),
    )
    authority = read_json_ref(plan["state_admission_authority"])
    authority["identity_map_sha256"] = digest(jsonl_bytes(ids))
    plan["state_admission_authority"] = dump(
        Path(plan["state_admission_authority"]["path"]), authority
    )
    plan["source_code_sha256"] = source_code_sha256()
    dump(path, plan)
    return {
        "plan": plan,
        "path": path,
        "out": out,
        "blobs": blobs,
        "expected": {k: digest(v) for k, v in blobs.items()},
        "shapes": shapes,
        "inputs": specs,
        "policies": {"R": R, "S": S, "C": C, "T": T, "M": M},
        "source_paths": raw_sources,
    }


def read_json_ref(r):
    return parse_json(Path(r["path"]).read_bytes())


@contextmanager
def trusted_fixture(f):
    with ExitStack() as stack:
        for name, value in [
            ("BLOBS", f["blobs"]),
            ("EXPECTED", f["expected"]),
            ("SHAPES", f["shapes"]),
        ]:
            stack.enter_context(patch.object(constants, name, value))
        yield
