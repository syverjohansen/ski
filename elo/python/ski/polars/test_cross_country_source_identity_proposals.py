import copy
import json
from pathlib import Path
import unittest

import cross_country_source_identity_proposals as subject


class SourceIdentityProposalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.raw = Path(__file__).with_name("cross_country_source_identity_proposals.json").read_bytes()
        cls.entries = subject.load_proposals(cls.raw)["entries"]

    def test_six_exact_proposals_no_runtime_permission(self):
        self.assertEqual({x["identity"]["canonical_athlete_id"] for x in self.entries},
                         {"20542", "10867", "1618", "12702", "6795", "12337"})
        for entry in self.entries:
            with self.subTest(entry=entry["source"]["raw_literal"]):
                result = subject.propose_identity(self.raw, subject.request_for_entry(entry))
                self.assertEqual(result["identity"], entry["identity"])
                self.assertFalse(result["runtime_adopted"])
                self.assertTrue(all(value is False for value in result["permissions"].values()))
                self.assertTrue(all(value is None for value in result["readiness"].values()))
                self.assertEqual(result["source"]["raw_literal"], entry["source"]["raw_literal"])

    def test_each_scope_and_identity_field_is_exact(self):
        request = subject.request_for_entry(self.entries[0])
        for field in request:
            changed = {**request, field: request[field] + "x"}
            with self.subTest(field=field), self.assertRaises(subject.SourceIdentityProposalError):
                subject.propose_identity(self.raw, changed)

    def test_no_coercion_missing_extra_or_permission_upgrade(self):
        request = subject.request_for_entry(self.entries[0])
        cases = [{**request, "fis_competitor_id": 238925},
                 {**request, "runtime_adopted": True},
                 {key: value for key, value in request.items() if key != "sex"},
                 {**request, "sex": True}, {**request, "source_url": ""}]
        for case in cases:
            with self.subTest(case=case), self.assertRaises(subject.SourceIdentityProposalError):
                subject.propose_identity(self.raw, case)

    def test_rehashed_self_proposal_cannot_change_trust(self):
        value = json.loads(self.raw)
        for path, replacement in [("runtime_enabled", True), ("schema_version", "v2")]:
            changed = copy.deepcopy(value); changed[path] = replacement
            with self.assertRaises(subject.SourceIdentityProposalError):
                subject.load_proposals(json.dumps(changed).encode())
        for key, replacement in [("canonical_athlete_id", "4506"), ("fis_code", "3500951")]:
            changed = copy.deepcopy(value); changed["entries"][0]["identity"][key] = replacement
            with self.assertRaises(subject.SourceIdentityProposalError):
                subject.load_proposals(json.dumps(changed).encode())

    def test_matli_and_other_sources_are_not_admitted(self):
        request = subject.request_for_entry(self.entries[0])
        for changed in [
            {**request, "raw_literal": "Gabriele Matli", "fis_competitor_id": "265468", "fis_code": "3290955"},
            {**request, "source_status_id": "2127866115141378451"},
            {**request, "logical_date": "2026-12-11"},
            {**request, "raw_literal": "erik johansson"},
        ]:
            with self.assertRaises(subject.SourceIdentityProposalError):
                subject.propose_identity(self.raw, changed)

    def test_archive_identity_does_not_imply_history_or_races(self):
        for entry in self.entries:
            if entry["identity"]["canonical_athlete_id"] not in {"6795", "12337"}:
                continue
            result = subject.propose_identity(self.raw, subject.request_for_entry(entry))
            self.assertIsNone(result["readiness"]["primary_history"])
            self.assertFalse(result["permissions"]["prediction_ledger_join"])
            self.assertFalse(result["permissions"]["participation_mask"])

    def test_user_erik_pair_does_not_merge_other_person(self):
        entry = next(e for e in self.entries if e["identity"]["canonical_athlete_id"] == "20542")
        self.assertEqual(entry["identity"]["fis_competitor_id"], "238925")
        self.assertEqual(entry["identity"]["fis_code"], "3502067")
        self.assertIsNotNone(entry["review"]["user_confirmation_sha256"])
        result = subject.propose_identity(self.raw, subject.request_for_entry(entry))
        self.assertFalse(result["permissions"]["historical_id_merge"])

    def test_result_mutation_and_non_bytes_do_not_mutate_trust(self):
        request = subject.request_for_entry(self.entries[0])
        first = subject.propose_identity(self.raw, request); first["identity"]["canonical_athlete_id"] = "4506"
        self.assertNotEqual(subject.propose_identity(self.raw, request)["identity"]["canonical_athlete_id"], "4506")
        for raw in [bytearray(self.raw), self.raw.decode(), b"", b"x" * (subject.MAX_BYTES + 1)]:
            with self.assertRaises(subject.SourceIdentityProposalError):
                subject.load_proposals(raw)


if __name__ == "__main__":
    unittest.main()
