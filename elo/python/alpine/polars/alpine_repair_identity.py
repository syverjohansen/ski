"""Import only externally pinned, individually reviewed identity recommendations.

No matching, allocation, metadata repair, or rating-state initialization occurs.
"""

from __future__ import annotations
import gzip
import re
from urllib.parse import urlparse, parse_qs
from bs4 import BeautifulSoup
from alpine_repair_common import (
    jsonl_bytes,
    require,
    digest,
    pinned_json,
    relative_file,
    calendar,
)

SUPPORT = "support_for_later_explicit_integration"


def biography_facts(body, profile):
    """Compare actual retained official biography fields, including precision."""

    def authority(url):
        u = urlparse(url)
        q = parse_qs(u.query, keep_blank_values=True)
        require(
            u.scheme == "https"
            and u.netloc == "www.fis-ski.com"
            and u.path == "/DB/general/athlete-biography.html"
            and not u.fragment,
            "official biography URL required",
        )
        require(
            q.get("sectorcode") == ["AL"]
            and q.get("competitorid") == [profile["fis_competitor_id"]],
            "biography source identity mismatch",
        )

    authority(profile["url"])
    authority(profile.get("final_url", profile["url"]))
    require(digest(body) == profile["sha256"], "uncompressed biography hash mismatch")
    s = BeautifulSoup(body, "html.parser")

    def info(label):
        nodes = s.find_all("li", id=label)
        require(len(nodes) == 1, f"unique biography {label} required")
        values = nodes[0].select(".profile-info__value")
        require(bool(values), f"biography {label} absent")
        return values[0].get_text(" ", strip=True)

    headers = s.find_all("h1")
    require(len(headers) == 1, "unique biography header required")
    for button in headers[0].select("button"):
        button.decompose()
    nation = s.select_one(".country__name-short")
    require(nation is not None, "biography nation absent")
    born = info("Birthdate")
    if re.fullmatch(r"[0-9]{4}", born):
        full, year, precision = None, born, "year"
    else:
        from datetime import datetime

        full = datetime.strptime(born, "%d-%m-%Y").date().isoformat()
        calendar(full)
        year, precision = full[:4], "day"
    gender = info("Gender")
    require(gender in ("Male", "Female"), "unknown biography sex")
    return {
        "official_name": headers[0].get_text(" ", strip=True),
        "fis_code": info("FIS Code"),
        "official_nation_code": nation.get_text(strip=True),
        "sex": "M" if gender == "Male" else "L",
        "official_birthdate_iso": full,
        "official_birth_year": year,
        "official_birthdate_precision": precision,
    }


def import_reviewed_bindings(spec, root, base_bindings):
    """All authority is supplied via the independently pinned repair plan.

    Both original and follow-up payload manifests and review decisions are bound.
    Source field equality is checked independently of proposal hashes.
    """
    manifests = []
    for ref in spec["evidence_manifests"]:
        m, path = pinned_json(ref, root)
        require(isinstance(m, dict) and m, "nonempty evidence manifest required")
        for name, expected in m.items():
            require(
                digest(relative_file(path.parent, name).read_bytes()) == expected,
                f"evidence hash mismatch: {name}",
            )
        manifests.append((m, path.parent))
    require(bool(manifests), "external evidence required")
    proposals, proposal_path = pinned_json(spec["proposals"], root)
    profiles, profiles_path = pinned_json(spec["profiles"], root)
    prior, _ = pinned_json(spec["prior_decisions"], root)
    decisions, _ = pinned_json(spec["decisions"], root)
    # Reviewed proposal/profile files themselves must be in a verified manifest.
    for refpath in (proposal_path, profiles_path):
        require(
            any(
                refpath.is_relative_to(directory)
                and str(refpath.relative_to(directory)) in manifest
                for manifest, directory in manifests
            ),
            "authority receipt outside verified manifests",
        )
    pmap, facts = {}, {}
    for p in proposals["proposals"]:
        key = p["source_identity_key"]
        require(
            key not in pmap
            and key == f"FIS:AL:{p['sex']}:competitor:{p['fis_competitor_id']}",
            "duplicate/invalid proposal source key",
        )
        pmap[key] = p
    for profile in profiles:
        key = f"FIS:AL:{profile['sex']}:competitor:{profile['fis_competitor_id']}"
        require(key in pmap and key not in facts, "duplicate/unexpected biography")
        body_path = relative_file(profiles_path.parent, profile["body_file"])
        require(
            any(
                body_path.is_relative_to(directory)
                and str(body_path.relative_to(directory)) in m
                for m, directory in manifests
            ),
            "unmanifested biography",
        )
        packed = body_path.read_bytes()
        require(
            digest(packed) == profile["compressed_sha256"],
            "compressed biography hash mismatch",
        )
        b = biography_facts(gzip.decompress(packed), profile)
        require(
            all(pmap[key].get(field) == value for field, value in b.items()),
            "proposal biography field/precision differs from source",
        )
        require(
            pmap[key]["official_profile_sha256"] == profile["sha256"]
            and pmap[key]["official_profile_url"] == profile["url"],
            "proposal biography receipt mismatch",
        )
        facts[key] = b
    require(set(facts) == set(pmap), "biography coverage mismatch")
    old = {d["source_identity_key"]: d for d in prior["individual_decisions"]}
    updated = decisions["individual_decisions"]
    require(
        len(old) == len(prior["individual_decisions"]) and len(updated) == len(old),
        "decision coverage/uniqueness mismatch",
    )
    mapping = {}
    for b in base_bindings:
        k = (b["sex"], b["fis_competitor_id"])
        require(
            k not in mapping and b["canonical_athlete_id"],
            "duplicate/empty accepted binding",
        )
        mapping[k] = dict(b)
    seen, supported = set(), 0
    for d in updated:
        key = d["source_identity_key"]
        require(
            key in old and key in pmap and key not in seen, "unknown/duplicate decision"
        )
        seen.add(key)
        before, p = old[key], pmap[key]
        if before["disposition"] == SUPPORT:
            require(d == before, "prior supported decision changed")
        if d["disposition"] != SUPPORT:
            require(d["disposition"] == "hold", "unknown decision disposition")
            continue
        cid = d["canonical_id_for_review"]
        require(
            cid
            and cid
            in (p.get("proposed_canonical_id"), p.get("held_candidate_canonical_id")),
            "decision canonical ID not in reviewed proposal",
        )
        require(
            d["official_name"] == facts[key]["official_name"],
            "decision name differs from source",
        )
        k = (p["sex"], p["fis_competitor_id"])
        require(k not in mapping, "reviewed binding overlaps base binding")
        mapping[k] = {
            "sex": k[0],
            "source_namespace": "FIS:AL",
            "fis_competitor_id": k[1],
            "fis_code": p["fis_code"],
            "canonical_athlete_id": cid,
            "decision_sha256": spec["decisions"]["sha256"],
            "proposal_sha256": spec["proposals"]["sha256"],
            "official_profile_sha256": p["official_profile_sha256"],
            "metadata_conditions": d["metadata_conditions"],
            "prior_rating_state_inferred": False,
        }
        supported += 1
    require(
        supported == spec["expected_supported_bindings"],
        "reviewed binding count mismatch",
    )
    rows = sorted(mapping.values(), key=lambda b: (b["sex"], b["fis_competitor_id"]))
    return rows, digest(jsonl_bytes(rows))
