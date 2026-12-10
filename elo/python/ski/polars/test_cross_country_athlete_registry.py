import csv
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

import cross_country_archive_identity as legacy
from cross_country_athlete_registry import (
    RegistryConflict, a_role_asof, canonical_view, load_registry, lookup,
    observe_participation, upsert, validate_rows, SEED_FIELDS, seed_view, from_seed_row,
)


def row(**changes):
    return dict(sex="M", fis_name="RAW FIS NAME", fis_competitor_id="123",
                fis_code="3000001", canonical_athlete_id="10", **changes)


def provider(**changes):
    result = dict(sex="M", flgr_competitor_id="77", display_name="Local Name",
                  flgr_name="RAW FLGR NAME", has_A="0", first_A_date="")
    result.update(changes)
    return result


def observation(**changes):
    result = dict(date="2021-12-01", category="WC", result="12", evidence="capture.json#row1")
    result.update(changes)
    return result


class AthleteRegistryTests(unittest.TestCase):
    def test_legacy_exact_dictionary_and_canonical_view(self):
        original = row(evidence="original.csv:7", binding_method="legacy")
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "registry.csv"
            fields = list(dict.fromkeys([*original, *provider(), "sector"]))
            # Mixed CSV rows necessarily have shared columns; compare unchanged
            # old rows before/after adding provider-only or other-sector rows.
            def write(rows):
                with p.open("w", newline="") as f:
                    w = csv.DictWriter(f, fields)
                    w.writeheader();w.writerows(rows)
            complete = {k: original.get(k, "") for k in fields}
            complete["sector"] = "CC";complete["has_A"] = "0"
            write([complete]);baseline = legacy.read_registry(p)
            non_a = {k: provider().get(k, "") for k in fields}
            non_a["sector"] = "CC"
            other = dict(complete, sector="AL", fis_competitor_id="9", fis_code="999", canonical_athlete_id="9")
            write([complete, non_a, other]);self.assertEqual(legacy.read_registry(p), baseline)
            self.assertEqual(baseline, [complete]);self.assertNotIn("", {r["canonical_athlete_id"] for r in baseline})
        self.assertEqual(canonical_view([original, provider()]), [original])

    def test_old_rows_unchanged_no_optional_fields_added(self):
        r = row(evidence="raw-proof", binding_method="persisted")
        self.assertEqual(canonical_view([r]), [r])
        self.assertEqual(set(canonical_view([r])[0]), set(r))

    def test_later_historical_attachment_same_row_and_idempotent(self):
        old = provider(other_names='["Older spelling"]')
        update = provider(canonical_athlete_id="42", fis_competitor_id="888", fis_code="3000008")
        once = upsert([old], update)
        self.assertEqual(len(once), 1);self.assertEqual(once[0]["flgr_competitor_id"], "77")
        self.assertEqual(once[0]["canonical_athlete_id"], "42")
        self.assertEqual(json.loads(once[0]["other_names"]), ["Older spelling"])
        self.assertEqual(upsert(once, update), once)

    def test_aliases_preserve_raw_names_and_display_name(self):
        old = provider(other_names='["Earlier"]')
        changed = provider(flgr_name="NEW RAW FLGR NAME", other_names='["Another"]')
        merged = upsert([old], changed)[0]
        self.assertEqual(merged["display_name"], "Local Name")
        self.assertEqual(merged["flgr_name"], "NEW RAW FLGR NAME")
        self.assertEqual(json.loads(merged["other_names"]), ["Earlier", "Another", "RAW FLGR NAME"])
        self.assertEqual(upsert([merged], changed), [merged])

    def test_identifier_namespaces_and_sector(self):
        fis = row();flgr = provider(flgr_competitor_id="123")
        self.assertEqual(lookup([fis, flgr], sex="M", flgr_competitor_id="123"), flgr)
        self.assertEqual(lookup([fis, flgr], sex="M", fis_competitor_id="123"), fis)
        self.assertIsNone(lookup([fis], sex="M", fis_code="123"))
        alpine = dict(fis, sector="AL")
        self.assertEqual(lookup([fis, alpine], sex="M", sector="AL", fis_competitor_id="123"), alpine)

    def test_conflicts_and_ambiguous_duplicates_not_auto_merged(self):
        a = row();b = dict(a, fis_competitor_id="456", fis_code="3000002", canonical_athlete_id="11")
        for action in [
            lambda: validate_rows([a, dict(a)]),
            lambda: upsert([a], dict(a, fis_code="3000002")),
            lambda: upsert([a, b], dict(a, canonical_athlete_id="11")),
            lambda: lookup([a, b], sex="M", fis_competitor_id="123", fis_code="3000002"),
            lambda: lookup([a], sex="L", fis_competitor_id="123"),
        ]:
            with self.assertRaises(RegistryConflict):action()
        aliases = [a, dict(b, canonical_athlete_id="10")]
        with self.assertRaises(RegistryConflict):lookup(aliases, sex="M", canonical_athlete_id="10")

    def test_required_native_and_schema(self):
        for r in [dict(sex="M", fis_code="3000001"), provider(has_A="true"), provider(has_A=True),
                  provider(other_names='"not a list"'), provider(first_A_date="2021-01-01"),
                  provider(has_A="1", first_A_date="2021-02-30")]:
            with self.assertRaises(ValueError):validate_rows([r])

    def test_csv_duplicate_headers_and_malformed_rows(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"r.csv"
            for text in ["sex,sex\nM,M\n", "sex,flgr_competitor_id\nM,77,extra\n", "sex,flgr_competitor_id\nM\n"]:
                p.write_text(text)
                with self.assertRaises(ValueError):load_registry(p)
            self.assertEqual(load_registry(Path(tmp)/"absent.csv"), [])

    def test_current_flag_never_historical_proof(self):
        for has_a in ["0", "1"]:
            d=a_role_asof(provider(has_A=has_a), "2026-12-05")
            self.assertIsNone(d["observed_A_before_D"]);self.assertTrue(d["requires_refresh"])
            self.assertFalse(d["pre_A_qualified"])

    def test_verified_first_date_strict_cutoff_and_no_identity_change(self):
        r=provider(has_A="1", first_A_date="2026-12-05")
        self.assertFalse(a_role_asof(r,"2026-12-04")["observed_A_before_D"])
        self.assertFalse(a_role_asof(r,"2026-12-05")["observed_A_before_D"])
        self.assertTrue(a_role_asof(r,"2026-12-06")["observed_A_before_D"])
        self.assertEqual(r["flgr_competitor_id"],"77")

    def test_dns_qualification_future_and_unknown_never_prior_A(self):
        for change in [dict(result="DNS"),dict(category="SPWQ"),dict(date="2026-12-06"),dict(result="unknown")]:
            d=a_role_asof(provider(),"2026-12-05",[observation(**change)])
            self.assertIsNone(d["observed_A_before_D"])
        for result in ["12","DNF","DSQ"]:
            self.assertTrue(a_role_asof(provider(),"2026-12-05",[observation(result=result)])["observed_A_before_D"])

    def test_participation_upsert_is_only_candidate_current_flag(self):
        original=[provider()];q=dict(sex="M",flgr_competitor_id="77")
        result=observe_participation(original,q,observation())
        self.assertEqual(result[0]["has_A"],"1");self.assertEqual(result[0]["first_A_date"],"")
        self.assertEqual(original[0]["has_A"],"0")
        self.assertEqual(observe_participation(original,q,observation(result="DNS")),original)
        self.assertEqual(observe_participation(result,q,observation()),result)
        later=observe_participation(result,q,observation(date="2022-01-01"))
        self.assertEqual(later[0]["first_recorded_A_date"],"2021-12-01")
        self.assertIsNone(a_role_asof(later[0],"2020-01-01")["observed_A_before_D"])

    def test_actual_legacy_prediction_canonical_output_unchanged(self):
        class Athlete(tuple):
            fis_code = "3000001"
            fis_competitor_id = "123"
        class Scores:
            def to_dict(self, orient):
                self.asserted = orient
                return [{"ID": "10", "Skier": "Accepted display", "Nation": "Norway", "Elo": 1450}]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/"fis_identity_aliases.csv").write_text("sex,fis_code,fis_competitor_id,fis_name,canonical_id\n")
            fields = ["sex", "fis_name", "fis_competitor_id", "fis_code", "canonical_athlete_id", "flgr_competitor_id", "has_A"]
            def write(rows):
                with (root/legacy.REGISTRY).open("w", newline="") as f:
                    w=csv.DictWriter(f,fields);w.writeheader();w.writerows(rows)
            write([row()])
            args=(Athlete(("RAW FIS NAME","Norway")), Scores(), "men", root, "2026-12-05")
            original=legacy.prediction_identity(*args)
            write([row(), dict(sex="M",fis_name="Provider only",flgr_competitor_id="77",has_A="0")])
            self.assertEqual(legacy.prediction_identity(*args), original)
            self.assertEqual(original,{"ID":"10","Skier":"Accepted display","Nation":"Norway","Elo":1450})

    def test_exact_actual_seed_header_roundtrip_and_no_empty_legacy_binding(self):
        fields=["Name","Country","Sex","Birthday","A-tier","FirstrecordedAdate","FirstSkiSportID","notes","FIScompetitorID","FIScode","FLGRID","Aliases"]
        self.assertEqual(list(SEED_FIELDS),fields)
        sample=dict(zip(fields,["Accepted Display","Norway","M","1990-03-04","1","2021-12-01","10","Name source variation: unresolved","","","",""]))
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"seed.csv"
            with p.open("w",newline="") as f:
                w=csv.DictWriter(f,fields);w.writeheader();w.writerow(sample)
            loaded=load_registry(p)
            self.assertEqual(seed_view(loaded),[sample])
            self.assertEqual(legacy.read_registry(p),[])
            self.assertEqual(lookup(loaded,sex="M",canonical_athlete_id="10")["display_name"],"Accepted Display")
            self.assertIsNone(a_role_asof(loaded[0],"2020-12-01")["observed_A_before_D"])
            self.assertTrue(a_role_asof(loaded[0],"2026-12-05")["observed_A_before_D"])
            self.assertNotIn("first_A_date",loaded[0])

    def test_country_birthday_conflicts_preserved_and_notes_idempotent(self):
        old=provider(country="Norway",birthday="1990-03-04",notes="EXPLAINED: spelling reviewed by user")
        incoming=provider(country="Sweden",birthday="1991-03-04",notes="UNRESOLVED: different source",binding_evidence="capture#row2")
        merged=upsert([old],incoming)[0]
        self.assertEqual(merged["country"],"Norway");self.assertEqual(merged["birthday"],"1990-03-04")
        for text in ["EXPLAINED", "UNRESOLVED: different source", "Sweden", "1991-03-04", "capture#row2"]:
            self.assertIn(text,merged["notes"])
        self.assertEqual(upsert([merged],incoming),[merged])
        upper=upsert([provider(Country="Norway",Birthday="1990-03-04")],provider(Country="Sweden",Birthday="1991-03-04"))[0]
        self.assertEqual(upper["Country"],"Norway");self.assertEqual(upper["Birthday"],"1990-03-04")

    def test_duplicate_historical_seed_rows_rejected(self):
        fields=list(SEED_FIELDS);r=dict(zip(fields,["Name","Nation","L","","1","2021-12-01","10","","","","",""]))
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"s.csv"
            with p.open("w",newline="") as f:
                w=csv.DictWriter(f,fields);w.writeheader();w.writerows([r,r])
            with self.assertRaises(RegistryConflict):load_registry(p)

    def test_recorded_and_verified_first_A_dates_cannot_contradict(self):
        verified = provider(has_A="1", first_A_date="2026-01-01")
        recorded = provider(has_A="1", first_recorded_A_date="2025-01-01")
        contradictory = dict(verified, first_recorded_A_date="2025-01-01")
        for action in (
            lambda: validate_rows([contradictory]),
            lambda: a_role_asof(contradictory, "2025-06-01"),
            lambda: upsert([verified], recorded),
            lambda: upsert([recorded], verified),
        ):
            with self.assertRaises(RegistryConflict):
                action()
        later_record = dict(verified, first_recorded_A_date="2026-02-01")
        self.assertEqual(validate_rows([later_record]), [later_record])
        self.assertTrue(a_role_asof(later_record, "2026-01-02")["observed_A_before_D"])
        self.assertEqual(verified["first_A_date"], "2026-01-01")
        self.assertEqual(recorded["first_recorded_A_date"], "2025-01-01")

    def test_provenance_and_first_date_conflicts_rejected(self):
        with self.assertRaises(RegistryConflict):upsert([provider(evidence="old")],provider(evidence="new"))
        r=provider(has_A="1",first_A_date="2022-01-01")
        with self.assertRaises(RegistryConflict):a_role_asof(r,"2026-12-05",[observation()])
        with self.assertRaises(ValueError):a_role_asof(provider(),"2026-12-05",[observation(evidence="")])


def seed(local='3675046',historical='',code='3675046'):
 d=dict(zip(SEED_FIELDS,['Name','Nation','L','','1','2021-01-01',historical,'','176087',code,'','']));d['LocalID']=local;return d

class LocalIDNamespaceTests(unittest.TestCase):
 def test_explicit_local_not_code_or_historical_fallback(self):
  d=from_seed_row(seed());self.assertEqual(d['canonical_athlete_id'],'3675046');self.assertEqual(d['firstskisport_id'],'');self.assertEqual(seed_view([d]),[seed()]);self.assertEqual(canonical_view([d])[0]['canonical_athlete_id'],'3675046')
  no_local=from_seed_row(seed(local='',historical='99'));self.assertEqual(no_local['canonical_athlete_id'],'');self.assertEqual(canonical_view([no_local]),[])
 def test_later_firstski_attaches_without_renumbering(self):
  row=from_seed_row(seed());later=from_seed_row(seed(historical='99'));result=upsert([row],later);self.assertEqual(len(result),1);self.assertEqual(result[0]['canonical_athlete_id'],'3675046');self.assertEqual(result[0]['firstskisport_id'],'99');self.assertEqual(upsert(result,later),result)
  with self.assertRaises(RegistryConflict):upsert(result,from_seed_row(seed(local='123',historical='99')))
 def test_distinct_sex_historical_namespaces(self):
  a=from_seed_row(seed(historical='99'));b=dict(a,sex='M',canonical_athlete_id='555',fis_competitor_id='1',fis_code='1111111');self.assertEqual(lookup([a,b],sex='M',firstskisport_id='99')['canonical_athlete_id'],'555')

if __name__ == "__main__":
    unittest.main()

class ReviewedLocalAliasTests(unittest.TestCase):
    def people(self):
        return [dict(sex='M', canonical_athlete_id='12652', firstskisport_id='12652',
                     display_name='Zhandui Ciren', country='China', fis_competitor_id='235439', fis_code='3120185'),
                dict(sex='M', canonical_athlete_id='18928', firstskisport_id='18928',
                     display_name='Cirenzhandui ??', country='China'),
                dict(sex='L', canonical_athlete_id='3467', firstskisport_id='3467',
                     display_name='Polina Seronosova', country='Belarus', fis_competitor_id='215892', fis_code='3665121'),
                dict(sex='L', canonical_athlete_id='-201564', firstskisport_id='',
                     display_name='Polina Seronosova', country='Russia')]

    def test_existing_and_canonical_lookup_preserves_all_source_rows(self):
        from copy import deepcopy
        from cross_country_athlete_registry import resolve_local_id
        rows = self.people(); before = deepcopy(rows)
        for sex, old, target in [('M','18928','12652'),('L','-201564','3467')]:
            self.assertEqual(resolve_local_id(old, sex=sex), target)
            self.assertEqual(lookup(rows, sex=sex, canonical_athlete_id=old),
                             lookup(rows, sex=sex, canonical_athlete_id=target))
        self.assertEqual(lookup(rows, sex='M', firstskisport_id='18928')['canonical_athlete_id'], '12652')
        self.assertEqual(rows, before)
        self.assertEqual(len(canonical_view(rows)), 2)

    def test_alias_upsert_keeps_canonical_id_and_legacy_record(self):
        rows = self.people(); old = dict(rows[1]); updated = upsert(rows, old)
        self.assertEqual(len(updated), 4)
        self.assertEqual(updated[1], old)
        self.assertEqual(updated[0]['canonical_athlete_id'], '12652')
        self.assertEqual(updated[0]['display_name'], 'Zhandui Ciren')
        self.assertEqual(upsert(updated, old), updated)

    def test_cycle_collision_sector_and_self_rejection(self):
        from cross_country_athlete_registry import resolve_local_id
        a = dict(sector='CC',sex='M',legacy_local_id='1',canonical_local_id='2',evidence='user-decision')
        for aliases in [[a,dict(a,canonical_local_id='3')], [a,dict(a,legacy_local_id='2',canonical_local_id='1')], [dict(a,canonical_local_id='1')]]:
            with self.assertRaises(RegistryConflict): resolve_local_id('1', sex='M', aliases=aliases)
        self.assertEqual(resolve_local_id('18928', sex='L'), '18928')
        self.assertEqual(resolve_local_id('18928', sex='M', sector='AL'), '18928')

    def test_same_event_one_group_retains_both_provenances(self):
        from cross_country_athlete_registry import group_resolved_results
        a = dict(Sex='M',ID='12652',Date='2022-02-11',Event='OWG-15C',Place='63',status='FINISHED',source='old.csv:1')
        b = dict(a,ID='18928',source='other.csv:2')
        groups = group_resolved_results([a,b],event_fields=('Date','Event'),result_fields=('Place','status'))
        self.assertEqual(len(groups),1);self.assertEqual(groups[0]['canonical_local_id'],'12652')
        self.assertEqual(groups[0]['source_rows'],[a,b])
        with self.assertRaises(RegistryConflict):
            group_resolved_results([a,dict(b,Place='62')],event_fields=('Date','Event'),result_fields=('Place','status'))
        self.assertEqual(len(group_resolved_results([a,dict(b,Date='2022-02-12')],event_fields=('Date','Event'),result_fields=('Place','status'))),2)

    def test_declared_event_key_required_and_source_ids_not_guessed(self):
        from cross_country_athlete_registry import group_resolved_results
        with self.assertRaises(ValueError):group_resolved_results([],event_fields=(),result_fields=('Place',))
        self.assertIsNone(lookup(self.people(),sex='M',fis_competitor_id='18928'))
        with self.assertRaises(RegistryConflict):lookup(self.people(),sex='M',canonical_athlete_id='18928',fis_code='DIFFERENT')
