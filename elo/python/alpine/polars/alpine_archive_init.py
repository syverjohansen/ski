"""Closed, externally reviewed archive reference metadata, never recovered Elo.

Validation returns evidence descriptors only. State materialization is a separate
function invoked by the released builder, never by the real-input preflight.
"""

from collections import Counter
import csv
from datetime import datetime
import gzip
import hashlib
import json
import io
import re
import subprocess
from contextlib import contextmanager
from pathlib import Path
from alpine_repair_common import (
    require,
    pinned_json,
    pinned_bytes,
    relative_file,
    object_hash,
    digest,
    calendar,
    stamped,
)
from alpine_repair_identity import biography_facts
from alpine_repair_admission import strict_vector

KIND = "reviewed_archive_reference_init"
PROVENANCE = "declared_reference_initialization_not_recovered_prior"
EVENT_FIELDS = (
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


def root_record_hash(value):
    # External root authority used ASCII escaping, unlike bundle/raw row hashes.
    return hashlib.sha256(
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()


@contextmanager
def _reference_stream(ref, root):
    if "git_repository" in ref:
        require(
            set(ref) == {"git_repository", "git_revision", "source_path", "sha256"}
            and re.fullmatch(r"[0-9a-f]{40}", ref["git_revision"]),
            "closed Git reference input required",
        )
        require(
            ref["source_path"]
            in (
                "elo/python/alpine/polars/excel365/all_men_scrape.csv",
                "elo/python/alpine/polars/excel365/all_ladies_scrape.csv",
            ),
            "unexpected reference Git path",
        )
        proc = subprocess.Popen(
            [
                "git",
                "-C",
                str(Path(ref["git_repository"]).resolve()),
                "show",
                ref["git_revision"] + ":" + ref["source_path"],
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            yield proc.stdout
            require(proc.wait() == 0, "cannot read pinned reference Git object")
        finally:
            proc.stdout.close()
            if proc.poll() is None:
                proc.terminate()
                proc.wait()
            proc.stderr.close()
    else:
        require(
            set(ref) == {"path", "sha256", "source_path"},
            "closed reference source required",
        )
        path = Path(ref["path"])
        path = path if path.is_absolute() else root / path
        with path.open("rb") as f:
            yield f


class _HashedReference(io.RawIOBase):
    """Hash exactly the bytes supplied to the CSV decoder, without owning input."""

    def __init__(self, source):
        super().__init__()
        self.source = source
        self.sha = hashlib.sha256()
        self.eof = False

    def readable(self):
        return True

    def readinto(self, buffer):
        chunk = self.source.read(len(buffer))
        if not chunk:
            self.eof = True
            return 0
        self.sha.update(chunk)
        buffer[:len(chunk)] = chunk
        return len(chunk)


def reference_rows(spec, root, targets):
    """Hash the single consumed CSV/Git stream; retain selected metadata only."""
    result = {k: [] for k in targets}
    pins = {}
    for sex, ref in spec.items():
        require(sex in ("M", "L"), "closed reference sex required")
        with _reference_stream(ref, root) as binary:
            consumed = _HashedReference(binary)
            buffered = io.BufferedReader(consumed)
            # Do not close the caller's Git pipe before its exit code is checked.
            text = io.TextIOWrapper(buffered, encoding="utf-8-sig", newline="")
            try:
                reader = csv.DictReader(text)
                require(
                    reader.fieldnames
                    and len(reader.fieldnames) == len(set(reader.fieldnames))
                    and {"ID", "Sex", "Date", "Skier", "Nation", "Birthday"}
                    <= set(reader.fieldnames),
                    "reference headers invalid",
                )
                for row in reader:
                    key = (sex, row["ID"])
                    if key not in targets:
                        continue
                    require(
                        row["Sex"] == sex and None not in row,
                        "reference sex/width invalid",
                    )
                    calendar(row["Date"])
                    result[key].append(
                        {
                            "line": reader.line_num,
                            "full_row_sha256": object_hash(row),
                            "row": row,
                        }
                    )
                require(consumed.eof, "reference parser did not consume full stream")
                require(
                    consumed.sha.hexdigest() == ref["sha256"],
                    "raw reference consumed byte hash differs",
                )
            finally:
                text.detach()
                buffered.close()
        pins[sex] = {"source_path": ref["source_path"], "sha256": ref["sha256"]}
    return result, pins


def date_of_birth(raw):
    """Explicit calendar projection of raw DOB; raw strings/rows are never edited."""
    require(isinstance(raw, str) and raw, "reference birthday empty")
    return datetime.fromisoformat(raw).date().isoformat()


def _records(value, idfield):
    rows = value["records"]
    m = {(r["sex"], r[idfield]): r for r in rows}
    require(len(m) == len(rows), "duplicate archive authority key")
    return m


def validate_archive_authority(
    spec, root, observations, identity_map, primary_keys, streams
):
    """Read/verify metadata only; does not create or return an Elo state vector."""
    policy, _ = pinned_json(spec["policy"], root)
    proposals, _ = pinned_json(spec["proposals"], root)
    decisions, _ = pinned_json(spec["decisions"], root)
    evidence, _ = pinned_json(spec["evidence"], root)
    pinned_bytes(spec["policy_review"], root)
    manifest, mp = pinned_json(spec["evidence_manifest"], root)
    for name, sha in manifest.items():
        require(
            digest(relative_file(mp.parent, name).read_bytes()) == sha,
            "archive evidence manifest drift",
        )
    for ref in ("proposals", "evidence", "source_evidence"):
        _, rp = pinned_json(spec[ref], root)
        require(
            rp.is_relative_to(mp.parent) and str(rp.relative_to(mp.parent)) in manifest,
            "archive evidence ref not in manifest",
        )
    require(
        policy.get("issuer") == "root"
        and policy.get("no_real_initialization_replay_or_publication_authorized")
        is True,
        "root implementation-only authority required",
    )
    require(
        policy["schema_id"]
        == "nordicnumbers.root-alpine-archive-prior-policy-decisions/v1"
        and policy["status"] == "R1_R2_R3_R4_approved_for_reviewed_implementation_only",
        "wrong archive policy role/schema",
    )
    require(
        policy["proposal_sha256"] == spec["proposals"]["sha256"]
        and policy["E_decisions_sha256"] == spec["decisions"]["sha256"]
        and policy["E_report_sha256"] == spec["policy_review"]["sha256"],
        "root proposal/review authority mismatch",
    )
    require(
        spec["authority_as_of"] == policy["issued_at"],
        "archive authority as-of retagged",
    )
    require(
        policy["accepted_evidence_revision"]
        == proposals["accepted_ski_revision"]
        == evidence["accepted_ski_revision"]
        and proposals["evidence_sha256"] == spec["evidence"]["sha256"],
        "archive source vintage/evidence mismatch",
    )
    source, _ = pinned_json(spec["source_evidence"], root)
    require(
        source["revision"] == policy["accepted_evidence_revision"],
        "reference source vintage differs",
    )
    source_pins = {p["path"]: p["sha256"] for p in source["files"]}
    for ref in spec["references"].values():
        require(
            source_pins.get(ref["source_path"]) == ref["sha256"],
            "reference catalog authority differs",
        )
    pm = _records(policy, "canonical_athlete_id")
    pr = _records(proposals, "canonical_athlete_id")
    ed = _records(decisions, "canonical_id")
    em = _records(evidence, "canonical_athlete_id")
    require(
        set(pm) == set(pr) == set(ed) == set(em)
        and len(pm) == spec["expected_records"],
        "archive policy membership differs",
    )
    require(
        Counter(r["policy_case"] for r in pm.values()) == spec["expected_cases"],
        "archive case counts differ",
    )
    profiles, pp = pinned_json(spec["profiles"], root)
    profiles = {(p["sex"], p["fis_competitor_id"]): p for p in profiles}
    bindings = {(b["sex"], b["canonical_athlete_id"]): b for b in identity_map}
    rows, pins = reference_rows(spec["references"], root, pm)
    descriptors = []
    for key, p in sorted(pm.items()):
        proposal, decision, ev = pr[key], ed[key], em[key]
        require(
            key not in primary_keys,
            "archive initialization cannot replace any accepted primary identity",
        )
        require(
            p["proposal_record_sha256"] == root_record_hash(proposal)
            and p["E_decision_record_sha256"] == root_record_hash(decision),
            "per-ID proposal/decision hash mismatch",
        )
        require(
            p["kind"] == KIND
            and p["provenance"] == PROVENANCE
            and p["last_event"] is None
            and p["prior_event"] is None
            and p["actual_state_created"] is False,
            "archive initializer role/prior retagged",
        )
        values = strict_vector(p["ratings"], streams)
        require(
            all(v == 1300.0 for v in values.values())
            and type(p["experience"]) is int
            and p["experience"] == 0,
            "archive provided BASE/experience policy differs",
        )
        require(
            proposal["existing_checkpoint"] is None
            and proposal["proposed_kind"] == KIND
            and proposal["prior_event"] is None
            and proposal["reviewed_state_admission_policy_sha256"] is None,
            "proposal is not root authority",
        )
        require(
            p["source_identity_key"]
            == proposal["source_identity_key"]
            == ev["source_identity_key"],
            "archive source identity differs",
        )
        binding = bindings.get(key)
        parts = p["source_identity_key"].split(":")
        require(
            binding
            and len(parts) == 5
            and parts[:2] == ["FIS", "AL"]
            and parts[2] == key[0]
            and parts[3] == "competitor"
            and binding["fis_competitor_id"] == parts[4]
            and binding["fis_code"] == ev["fis_code"],
            "existing canonical/source binding absent",
        )
        own = [
            r
            for r in observations
            if r["sex"] == key[0]
            and r["fis_competitor_id"] == parts[4]
            and r["elo_eligible"]
        ]
        require(own, "approved archive ID has no eligible observation")
        first = min(own, key=lambda r: (r["date"], r["race"]))
        require(
            p["effective_event"]
            == proposal["first_own_eligible_event"]
            == decision["first_eligible_event"]
            == ev["first_own_eligible_event"],
            "per-ID effective event authority differs",
        )
        effective = p["effective_event"]
        require(
            all(
                first[k] == effective[k] for k in effective if k != "source_body_sha256"
            )
            and first["source_sha256"] == effective["source_body_sha256"],
            "archive first own eligible event/body mismatch",
        )
        profile = profiles.get((key[0], parts[4]))
        require(profile is not None, "raw official biography authority absent")
        packed = relative_file(pp.parent, profile["body_file"]).read_bytes()
        require(
            digest(packed) == profile["compressed_sha256"],
            "archive packed biography differs",
        )
        bio = biography_facts(gzip.decompress(packed), profile)
        known = ev["official_biography"]
        require(
            profile["url"] == known["url"]
            and profile["sha256"] == known["sha256"]
            and bio
            == {
                "official_name": known["name"],
                "fis_code": ev["fis_code"],
                "official_nation_code": known["nation_code"],
                "sex": key[0],
                "official_birthdate_iso": known["birthdate_iso"],
                "official_birth_year": known["birth_year"],
                "official_birthdate_precision": known["precision"],
            },
            "archive raw biography fields/precision differ",
        )
        earlier = [r for r in rows[key] if r["row"]["Date"] < effective["date"]]
        require(
            len(earlier) == decision["earlier_reference_rows"] and earlier,
            "strict-earlier reference membership differs",
        )
        groups = Counter(date_of_birth(r["row"]["Birthday"]) for r in earlier)
        require(
            dict(groups) == decision["reference_DOB_groups"]
            and sorted(groups) == proposal["all_reference_birthday_values"],
            "raw reference DOB groups differ",
        )
        selected = max(earlier, key=lambda r: r["row"]["Date"])
        require(
            sum(r["row"]["Date"] == selected["row"]["Date"] for r in earlier) == 1,
            "ambiguous latest reference metadata",
        )
        ref = p["reference_metadata"]
        raw = selected["row"]
        require(
            ref
            == {
                "path": proposal["reference_seed_path"],
                "line": selected["line"],
                "full_row_sha256": selected["full_row_sha256"],
                "date": raw["Date"],
                "not_prior_rating_event": True,
            }
            and ref["line"]
            == proposal["reference_seed_line"]
            == decision["selected_reference_line"]
            and ref["full_row_sha256"] == proposal["reference_seed_full_row_sha256"],
            "raw selected reference differs",
        )
        require(
            pins[key[0]]["source_path"] == ref["path"]
            and raw["Skier"] == proposal["accepted_canonical_name"]
            and raw["Nation"] == proposal["accepted_canonical_nation"],
            "reference canonical metadata differs",
        )
        case = p["policy_case"]
        if case == "R1":
            require(
                decision["recommendation"]
                == "R1_reference_domain_policy_with_conditions"
                and proposal["mechanical_current_domain"] == "pass"
                and len(groups) == 1,
                "R1 is not an eligible reference-domain record",
            )
            subset = earlier
        elif case == "R2":
            require(
                key == ("L", "5945")
                and decision["recommendation"]
                == "R2_three_official_DOB_subset_exception"
                and bio["official_birthdate_iso"] == "2006-11-15",
                "R2 scope differs",
            )
            subset = [
                r
                for r in earlier
                if date_of_birth(r["row"]["Birthday"]) == bio["official_birthdate_iso"]
            ]
            require(
                len(earlier) == 7 and len(subset) == 3,
                "R2 exact metadata subset differs",
            )
        elif case == "R3":
            require(
                key == ("L", "6226")
                and decision["recommendation"] == "R3_official_DOB_state_only_exception"
                and bio["official_birthdate_iso"] == "2007-06-26",
                "R3 scope differs",
            )
            subset = [
                r
                for r in earlier
                if date_of_birth(r["row"]["Birthday"]) == bio["official_birthdate_iso"]
            ]
            require(
                len(earlier) == 6 and not subset,
                "R3 has changed or matching accepted reference DOB",
            )
        else:
            require(False, "unknown archive policy case")
        require(
            datetime.fromisoformat(raw["Birthday"]).date().isoformat()
            < effective["date"],
            "reference metadata age invalid",
        )
        require(
            p["metadata_conditions_to_preserve"]
            == decision["metadata_flags"]
            == ev["metadata_flags"],
            "archive metadata conditions changed",
        )
        descriptors.append(
            {
                "sex": key[0],
                "canonical_athlete_id": key[1],
                "source_identity_key": p["source_identity_key"],
                "policy_case": case,
                "effective_event": {k: first[k] for k in EVENT_FIELDS},
                "policy_sha256": spec["policy"]["sha256"],
                "policy_record_sha256": root_record_hash(p),
                "proposal_sha256": spec["proposals"]["sha256"],
                "proposal_record_sha256": root_record_hash(proposal),
                "decisions_sha256": spec["decisions"]["sha256"],
                "decision_record_sha256": root_record_hash(decision),
                "evidence_sha256": spec["evidence"]["sha256"],
                "reference_source_sha256": pins[key[0]]["sha256"],
                "selected_reference_line": selected["line"],
                "selected_reference_full_row_sha256": selected["full_row_sha256"],
                "raw_reference_rows": earlier,
                "raw_reference_rowset_sha256": object_hash(earlier),
                "eligible_metadata_subset": subset,
                "eligible_metadata_subset_sha256": object_hash(subset),
                "eligible_metadata_subset_count": len(subset),
                "official_biography": bio,
                "official_biography_sha256": profile["sha256"],
                "metadata_conditions": p["metadata_conditions_to_preserve"],
            }
        )
    return descriptors


def archive_state(descriptor, policy_record, streams):
    """Called only by the released builder (tiny synthetic tests excepted)."""
    d = descriptor
    require(
        root_record_hash(policy_record) == d["policy_record_sha256"],
        "materializer needs exact externally verified policy record",
    )
    values = strict_vector(policy_record["ratings"], streams)
    require(
        all(v == 1300.0 for v in values.values())
        and type(policy_record["experience"]) is int
        and policy_record["experience"] == 0,
        "materializer policy values differ",
    )
    return stamped(
        {
            "sex": d["sex"],
            "canonical_athlete_id": d["canonical_athlete_id"],
            "ratings": values,
            "experience": policy_record["experience"],
            "last_event": None,
            "admission_kind": KIND,
            "admission_provenance": PROVENANCE,
            "admission_effective_event": d["effective_event"],
            "admission_receipt_sha256": d["policy_sha256"],
            "admission_policy_record_sha256": d["policy_record_sha256"],
            "admission_proposal_record_sha256": d["proposal_record_sha256"],
            "admission_decision_record_sha256": d["decision_record_sha256"],
            "archive_reference_authority": d,
            "last_stream_update_keys": {s: None for s in streams},
            "checkpoint_id": "archive-declared:" + d["policy_record_sha256"],
            "source_row_identity": None,
            "source_row_sha256": None,
            "rollover_operation_receipt": {
                "operation": "none_declared_reference_scope_init"
            },
        },
        "state_sha256",
    )
