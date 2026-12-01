"""Explicit newcomer admission policy and isolated candidate reservations.

This is not a local-ID allocator or a production registry writer. All authority
comes from externally pinned plan inputs; no proposal approval flag is trusted.
"""

import csv
import gzip
import io
from alpine_repair_common import (
    require,
    pinned_json,
    pinned_bytes,
    relative_file,
    digest,
    stamped,
    finite,
)
from alpine_repair_identity import biography_facts

PROVENANCE = "declared_cold_start_not_recovered_prior"


def strict_vector(values, streams):
    require(
        isinstance(values, dict) and set(values) == set(streams),
        "exact eight-stream vector required",
    )
    require(
        all(type(v) in (int, float) for v in values.values()),
        "ratings must be exact numeric types, never bool/string",
    )
    return {s: finite(values[s], s) for s in streams}


def check_collisions(spec, root, binding):
    """Recheck pinned current catalogs/registry; caller holds reservation lock."""
    require(
        len(spec["collision_sources"]) == 5, "five reviewed collision sources required"
    )
    for item in spec["collision_sources"]:
        data, _ = pinned_bytes(item["file"], root)
        reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig")))
        require(
            reader.fieldnames and len(reader.fieldnames) == len(set(reader.fieldnames)),
            "collision catalog headers invalid",
        )
        require(
            item["id_field"] in reader.fieldnames,
            "collision canonical ID field missing",
        )
        for r in reader:
            sex = r[item["sex_field"]] if item["sex_field"] else item["sex"]
            require(sex in ("M", "L"), "collision catalog sex invalid")
            if sex != binding["sex"]:
                continue
            require(
                r[item["id_field"]] != binding["canonical_athlete_id"],
                "canonical token collision",
            )
            if "fis_competitor_id" in r:
                require(
                    r["fis_competitor_id"] != binding["fis_competitor_id"]
                    and r.get("fis_code") != binding["fis_code"],
                    "new accepted source crosswalk requires reconciliation",
                )
    registry, _ = pinned_json(spec["current_registry"], root)
    require(
        registry["schema_version"] == "nordicnumbers.alpine-canonical-registry/v1",
        "current canonical registry required",
    )
    for r in registry["entries"]:
        require(
            (r["sex"], r["canonical_athlete_id"])
            != (binding["sex"], binding["canonical_athlete_id"]),
            "live canonical registry collision",
        )
        require(
            (r["source_namespace"], r["sex"], r["fis_competitor_id"])
            != (
                binding["source_namespace"],
                binding["sex"],
                binding["fis_competitor_id"],
            ),
            "live source registry collision",
        )


def prepare_admission(spec, root, observations, identity_map, streams, code_sha256):
    policy, _ = pinned_json(spec["policy"], root)
    request, _ = pinned_json(spec["request"], root)
    review, _ = pinned_bytes(spec["policy_review"], root)
    adapter, _ = pinned_json(spec["adapter_review"], root)
    pinned_bytes(spec["consumer_review"], root)
    require(
        policy["schema_id"] == "nordicnumbers.root-alpine-newcomer-policy-decision/v1"
        and policy["status"] == "N1_P1_approved_for_reviewed_implementation_only",
        "explicit root N1/P1 policy required",
    )
    require(
        policy["request_sha256"] == spec["request"]["sha256"]
        and policy["E_review_report_sha256"] == digest(review),
        "root policy request/review authority differs",
    )
    require(
        policy["accepted_source_revision"] == request["accepted_ski_revision"],
        "admission catalog vintage differs",
    )
    sk = policy["source_key"]
    n1 = policy["N1"]
    p1 = policy["P1"]
    require(
        sk
        == {
            "namespace": request["source_namespace"],
            "sex": request["sex"],
            "competitor_id": request["fis_competitor_id"],
            "fis_code": request["fis_code"],
        },
        "policy source identity differs",
    )
    require(
        n1["namespace"] == "registered_fis_alpine_token_v1"
        and n1["proposed_id"] == f"fis-{sk['sex'].lower()}-{sk['competitor_id']}",
        "unapproved persistent token namespace",
    )
    require(
        adapter
        == {
            "phase": "string_namespace_adapter_review",
            "namespace": n1["namespace"],
            "source_code_sha256": code_sha256,
            "consumer_review_sha256": spec["consumer_review"]["sha256"],
        },
        "exact persisted and consumer adapter review required",
    )
    p_ratings = strict_vector(p1["ratings"], streams)
    require(
        all(v == 1300.0 for v in p_ratings.values())
        and type(p1["experience"]) is int
        and p1["experience"] == 0
        and p1["prior_event"] is None
        and p1["existing_archive_ids_covered"] is False,
        "sole scoped cold-start policy differs",
    )
    require(
        n1["effective_event"] == request["first_eligible_event_in_repaired_scope"],
        "effective event policy differs",
    )
    own = [
        r
        for r in observations
        if r["sex"] == sk["sex"] and r["fis_competitor_id"] == sk["competitor_id"]
    ]
    require(
        own
        and not any(
            b["sex"] == sk["sex"] and b["fis_competitor_id"] == sk["competitor_id"]
            for b in identity_map
        ),
        "newcomer already mapped or missing",
    )
    first = min(
        (r for r in own if r["elo_eligible"]), key=lambda r: (r["date"], r["race"])
    )
    ev = n1["effective_event"]
    for k in (
        "source_namespace",
        "source_event_id",
        "stage",
        "sex",
        "date",
        "season",
        "race",
        "discipline",
        "result_status",
        "elo_eligible",
    ):
        require(
            first[k] == ev[k],
            "first eligible event/identity status differs from authority",
        )
    require(
        first["source_sha256"] == ev["source_body_sha256"]
        and first["fis_code"] == sk["fis_code"],
        "admission event body/code differs",
    )
    profiles, pp = pinned_json(spec["profiles"], root)
    profiles = [
        p
        for p in profiles
        if p["sex"] == sk["sex"] and p["fis_competitor_id"] == sk["competitor_id"]
    ]
    require(len(profiles) == 1, "unique externally retained biography required")
    profile = profiles[0]
    packed = relative_file(pp.parent, profile["body_file"]).read_bytes()
    require(
        digest(packed) == profile["compressed_sha256"],
        "admission compressed biography differs",
    )
    facts = biography_facts(gzip.decompress(packed), profile)
    bio = request["official_biography"]
    require(
        profile["url"] == bio["url"]
        and profile["sha256"] == bio["sha256"]
        and facts
        == {
            "official_name": bio["name"],
            "fis_code": sk["fis_code"],
            "official_nation_code": bio["nation_code"],
            "sex": sk["sex"],
            "official_birthdate_iso": bio["birthdate_iso"],
            "official_birth_year": bio["birthdate_iso"][:4],
            "official_birthdate_precision": bio["birthdate_precision"],
        },
        "admission biography fields/precision differ",
    )
    binding = {
        "source_namespace": sk["namespace"],
        "sex": sk["sex"],
        "fis_competitor_id": sk["competitor_id"],
        "fis_code": sk["fis_code"],
        "canonical_namespace": n1["namespace"],
        "canonical_athlete_id": n1["proposed_id"],
        "policy_sha256": spec["policy"]["sha256"],
        "official_profile_sha256": profile["sha256"],
        "prior_rating_state_inferred": False,
    }
    require(
        not any(
            (b["sex"], b["canonical_athlete_id"])
            == (binding["sex"], binding["canonical_athlete_id"])
            for b in identity_map
        ),
        "newcomer canonical mapping collision",
    )
    check_collisions(spec, root, binding)
    event_fields = (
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
    state = stamped(
        {
            "sex": sk["sex"],
            "canonical_athlete_id": n1["proposed_id"],
            "ratings": p_ratings,
            "experience": 0,
            "last_event": None,
            "admission_effective_event": {k: first[k] for k in event_fields},
            "admission_provenance": PROVENANCE,
            "last_stream_update_keys": {s: None for s in streams},
            "checkpoint_id": "declared-admission:" + spec["policy"]["sha256"],
            "source_row_identity": None,
            "source_row_sha256": None,
            "rollover_operation_receipt": {
                "operation": "none_declared_scope_cold_start"
            },
            "admission_receipt_sha256": spec["policy"]["sha256"],
        },
        "state_sha256",
    )
    return binding, state


def reservation_entries(data, binding, bundle_id):
    """Pure validation; mutation happens only under the isolated writer lock."""
    require(
        data["schema_version"] == "nordicnumbers.alpine-candidate-reservations/v1",
        "reservation ledger schema differs",
    )
    for r in data["entries"]:
        require(
            (r["sex"], r["canonical_athlete_id"])
            != (binding["sex"], binding["canonical_athlete_id"]),
            "in-flight canonical reservation collision",
        )
        require(
            (r["source_namespace"], r["sex"], r["fis_competitor_id"])
            != (
                binding["source_namespace"],
                binding["sex"],
                binding["fis_competitor_id"],
            ),
            "in-flight source reservation collision",
        )
    return [
        *data["entries"],
        {
            **binding,
            "bundle_id": bundle_id,
            "status": "candidate_pending",
            "production_registration": False,
        },
    ]
