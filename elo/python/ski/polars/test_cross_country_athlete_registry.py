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


class ReviewedFisSourceAliasTests(unittest.TestCase):
    def people(self):
        return [dict(sex="M",canonical_athlete_id="100",fis_competitor_id="211475",fis_code="3250038",display_name="Snorri Einarsson")]

    def test_both_profiles_both_codes_and_exact_historical_pairs(self):
        rows=self.people()
        for field,value in [("fis_competitor_id","211475"),("fis_competitor_id","110464"),("fis_code","3250038"),("fis_code","3420468")]:
            self.assertEqual(lookup(rows,sex="M",**{field:value}),rows[0])
        for native,code in [("211475","3250038"),("211475","3420468"),("110464","3420468")]:
            self.assertEqual(lookup(rows,sex="M",fis_competitor_id=native,fis_code=code),rows[0])
        self.assertEqual(canonical_view(rows),rows)
        from cross_country_athlete_registry import FIS_SOURCE_ALIASES
        self.assertEqual({(a["fis_competitor_id"],a["fis_code"]) for a in FIS_SOURCE_ALIASES if a["sex"]=="M" and a["canonical_athlete_id"]=="100"}, {("211475","3250038"),("211475","3420468"),("110464","3420468")})
        self.assertTrue(all(a["evidence"] for a in FIS_SOURCE_ALIASES))

    def test_existing_historical_registry_dictionary_remains_compatible(self):
        rows=self.people();rows[0]["fis_code"]="3420468"
        before=[dict(r) for r in rows]
        self.assertEqual(lookup(rows,sex="M",fis_competitor_id="211475",fis_code="3250038"),rows[0])
        self.assertEqual(lookup(rows,sex="M",fis_competitor_id="110464",fis_code="3420468"),rows[0])
        self.assertEqual(canonical_view(rows),before);self.assertEqual(rows,before)

    def test_conflicting_person_and_unreviewed_pair_rejected(self):
        for query in [dict(fis_competitor_id="110464",fis_code="3250038"),dict(fis_competitor_id="999",fis_code="3420468"),dict(fis_competitor_id="211475",fis_code="999"),dict(fis_competitor_id="110464",canonical_athlete_id="99")]:
            with self.assertRaises(RegistryConflict): lookup(self.people(),sex="M",**query)
        with self.assertRaises(RegistryConflict): lookup(self.people(),sex="L",fis_code="3420468")
        other=dict(sex="M",canonical_athlete_id="99",fis_competitor_id="110464",fis_code="123")
        with self.assertRaises(RegistryConflict):lookup(self.people()+[other],sex="M",fis_code="3420468")
        from cross_country_athlete_registry import FIS_SOURCE_ALIASES
        aliases=[*FIS_SOURCE_ALIASES,dict(FIS_SOURCE_ALIASES[0],canonical_athlete_id="99")]
        with self.assertRaises(RegistryConflict):lookup(self.people(),sex="M",fis_code="3420468",source_aliases=aliases)

    def test_same_event_dedup_retains_original_provider_provenance(self):
        from cross_country_athlete_registry import group_resolved_results
        sources=[]
        for native,code in [("211475","3420468"),("110464","3420468")]:
            person=lookup(self.people(),sex="M",fis_competitor_id=native,fis_code=code)
            sources.append(dict(Sex="M",ID=person["canonical_athlete_id"],Event="fixture-race",Place="10",native=native,code=code))
        groups=group_resolved_results(sources,event_fields=("Event",),result_fields=("Place",))
        self.assertEqual(len(groups),1);self.assertEqual(groups[0]["source_rows"],sources)
        self.assertEqual([r["native"] for r in groups[0]["source_rows"]],["211475","110464"])


def write_unified_snorri(root):
    from cross_country_athlete_registry import SEED_FIELDS_WITH_LOCAL_ID
    item={f:"" for f in SEED_FIELDS_WITH_LOCAL_ID}
    item.update(Name="Snorri Einarsson",Country="Norway",Sex="M",LocalID="100",FirstSkiSportID="100",FIScompetitorID="211475",FIScode="3250038")
    with (root/"athlete_registry.csv").open("w",newline="") as f:
        w=csv.DictWriter(f,SEED_FIELDS_WITH_LOCAL_ID);w.writeheader();w.writerow(item)


class ReviewedFisConsumerTests(unittest.TestCase):
    def test_prediction_consumer_uses_same_existing_rating_row(self):
        class Athlete(tuple):
            fis_competitor_id="110464"
            fis_code="3420468"
        class Scores:
            def to_dict(self, orient):
                return [dict(ID="100",Skier="Accepted name",Nation="Norway",Elo=1450)]
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            people=[dict(sex="M",canonical_athlete_id="10",fis_competitor_id="123",fis_code="3000001",display_name="Legacy unrelated")]
            write_unified_snorri(root)
            with (root/legacy.REGISTRY).open("w",newline="") as f:
                w=csv.DictWriter(f,list(people[0]));w.writeheader();w.writerows(people)
            (root/"fis_identity_aliases.csv").write_text("sex,fis_code,fis_competitor_id,fis_name,canonical_id\n")
            result=legacy.prediction_identity(Athlete(("Captured old name","Norway")),Scores(),"men",root,"2011-11-21")
            self.assertEqual(result,dict(ID="100",Skier="Accepted name",Nation="Norway",Elo=1450))
            Athlete.fis_code="3250038"
            with self.assertRaises(legacy.PredictionIdentityHold):
                legacy.prediction_identity(Athlete(("Name","Norway")),Scores(),"men",root,"2011-11-21",allow_unrated=False)

    def _results_consumer_fixture(self, stale):
        import cross_country_results_identity as identities
        with tempfile.TemporaryDirectory() as tmp:
            output=Path(tmp)/"out"
            root=Path(tmp)/"inputs";root.mkdir()
            def write(name,rows,fields=None):
                path=root/name
                with path.open("w",newline="") as f:
                    w=csv.DictWriter(f,fields or list(rows[0]));w.writeheader();w.writerows(rows)
                return path
            men=write("men.csv",[dict(ID="100",Skier="Accepted name",Nation="Norway",Date="2011-01-01")])
            women=write("ladies.csv",[],["ID","Skier","Nation","Date"])
            old_rows=[dict(sex="M",canonical_athlete_id="10",fis_competitor_id="123",fis_code="3000001",display_name="Legacy unrelated")]
            if stale:old_rows.append(dict(old_rows[0],canonical_athlete_id="100",fis_competitor_id="211475",fis_code="3420468"))
            write(legacy.REGISTRY,old_rows)
            write_unified_snorri(root)
            aliases=write("aliases.csv",[],["sex","fis_code","fis_competitor_id","fis_name","canonical_id"])
            results=write("source.csv",[dict(sex="M",fis_competitor_id=native,fis_code=code,name="Snorri Einarsson",nation="NOR",date=day) for native,code,day in [("110464","3420468","2011-11-20"),("211475","3420468","2011-01-01"),("211475","3250038","2020-01-01")]])
            old=identities.load_nation_names
            nation= root/"nations.json";nation.write_text('{"nations":[{"code":"NOR","name":"Norway"}]}')
            identities.load_nation_names=lambda:old(nation)
            try:
                report=identities.map_identities(results=results,men_chrono=men,ladies_chrono=women,aliases_path=aliases,output_dir=output)
            finally:identities.load_nation_names=old
            persisted=legacy.read_registry(output/legacy.REGISTRY)
            self.assertEqual(len(persisted),2)
            self.assertTrue(any(r["canonical_athlete_id"]=="10" and r["fis_code"]=="3000001" for r in persisted))
            persisted=[r for r in persisted if r["canonical_athlete_id"]=="100"]
            self.assertEqual((persisted[0]["fis_competitor_id"],persisted[0]["fis_code"],persisted[0]["canonical_athlete_id"]),("211475","3250038","100"))
            with (output/"mapped_results.csv").open() as handle:
                mapped=list(csv.DictReader(handle))
            self.assertEqual(len(mapped),3)
            self.assertEqual([(r["fis_competitor_id"],r["fis_code"]) for r in mapped],[("110464","3420468"),("211475","3420468"),("211475","3250038")])
            self.assertEqual((mapped[0]["fis_competitor_id"],mapped[0]["fis_code"],mapped[0]["canonical_athlete_id"]),("110464","3420468","100"))

    def test_results_consumer_preserves_raw_pair_and_single_primary_binding(self):
        for stale in [False,True]:
            with self.subTest(stale=stale):self._results_consumer_fixture(stale)



class RuntimeRegistryLayoutTests(unittest.TestCase):
    def test_sibling_current_registry_plus_absent_or_stale_legacy_person(self):
        for stale in [False,True]:
            with self.subTest(stale=stale), tempfile.TemporaryDirectory() as tmp:
                root=Path(tmp);write_unified_snorri(root)
                unrelated=dict(sex="M",canonical_athlete_id="10",fis_competitor_id="123",fis_code="3000001",display_name="Retain this reviewed dictionary",binding_evidence="original-proof")
                people=[unrelated]
                if stale:people.append(dict(unrelated,canonical_athlete_id="100",fis_competitor_id="211475",fis_code="3420468"))
                with (root/legacy.REGISTRY).open("w",newline="") as f:
                    w=csv.DictWriter(f,list(unrelated));w.writeheader();w.writerows(people)
                (root/"fis_identity_aliases.csv").write_text("sex,fis_code,fis_competitor_id,fis_name,canonical_id\n")
                class Athlete(tuple):
                    fis_competitor_id="110464"
                    fis_code="3420468"
                class Scores:
                    def to_dict(self, orient):return [dict(ID="100",Skier="Accepted",Nation="Norway",Elo=1450)]
                self.assertEqual(legacy.prediction_identity(Athlete(("Source name","Norway")),Scores(),"men",root,"2011-11-21")["ID"],"100")
                combined=legacy.read_registry(root/legacy.REGISTRY)
                self.assertIn(unrelated,combined);self.assertEqual(len(combined),2)
                for native,code in [("211475","3250038"),("211475","3420468"),("110464","3420468")]:
                    result=lookup(combined,sex="M",fis_competitor_id=native,fis_code=code)
                    self.assertEqual(result["canonical_athlete_id"],"100")
                    self.assertEqual((result["fis_competitor_id"],result["fis_code"]),("211475","3250038"))
                combined[0]["display_name"]="external mutation"
                self.assertIn(unrelated,legacy.read_registry(root/legacy.REGISTRY))

    def test_conflicting_sibling_binding_rejected_and_cache_invalidates(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);write_unified_snorri(root)
            old=dict(sex="M",canonical_athlete_id="99",fis_competitor_id="211475",fis_code="3250038")
            path=root/legacy.REGISTRY
            self.assertEqual(len(legacy.read_registry(path)),1)
            with path.open("w",newline="") as f:
                w=csv.DictWriter(f,list(old));w.writeheader();w.writerow(old)
            with self.assertRaises(RegistryConflict):legacy.read_registry(path)


class PriorityReviewedIdentityTests(unittest.TestCase):
    def people(self):
        return [dict(sex="M",canonical_athlete_id="314",firstskisport_id="314",fis_competitor_id="32130",fis_code="1369446",display_name="Alexey Kuritsyn",country="Belarus"),
                dict(sex="M",canonical_athlete_id="460",firstskisport_id="460",display_name="Alexey Kouritsyn",country="Russia"),
                dict(sex="L",canonical_athlete_id="1299",fis_competitor_id="151417",fis_code="3665018",display_name="Ekaterina Vinogradova",birthday="1977-09-03",country="Belarus"),
                dict(sex="L",canonical_athlete_id="5002",display_name="Ekaterina Ivanova",birthday="1996-09-30",country="Russia")]

    def test_kouritsyn_old_ids_resolve_without_country_or_source_row_rewrite(self):
        from cross_country_athlete_registry import resolve_local_id
        people=self.people();before=[dict(r) for r in people]
        self.assertEqual(resolve_local_id("460",sex="M"),"314")
        self.assertEqual(lookup(people,sex="M",canonical_athlete_id="460"),lookup(people,sex="M",canonical_athlete_id="314"))
        self.assertEqual(lookup(people,sex="M",firstskisport_id="460")["canonical_athlete_id"],"314")
        self.assertEqual(lookup(people,sex="M",fis_competitor_id="32130")["canonical_athlete_id"],"314")
        self.assertEqual(people,before);self.assertEqual(people[1]["country"],"Russia")
        self.assertEqual(resolve_local_id("460",sex="L"),"460")
        self.assertEqual(resolve_local_id("460",sex="M",sector="AL"),"460")

    def test_vinogradova_both_provider_profiles_only_resolve_1977_person(self):
        people=self.people();before=[dict(r) for r in people]
        for native in ["109430","151417"]:
            resolved=lookup(people,sex="L",fis_competitor_id=native,fis_code="3665018")
            self.assertEqual((resolved["canonical_athlete_id"],resolved["birthday"]),("1299","1977-09-03"))
        self.assertEqual(lookup(people,sex="L",fis_code="3665018")["canonical_athlete_id"],"1299")
        self.assertEqual(lookup(people,sex="L",canonical_athlete_id="5002"),people[3])
        self.assertEqual(people,before)
        self.assertEqual(len([r for r in canonical_view(people) if r["sex"]=="L"]),1)
        with self.assertRaises(RegistryConflict):lookup(people,sex="L",fis_competitor_id="109430",canonical_athlete_id="5002")
        with self.assertRaises(RegistryConflict):lookup(people,sex="M",fis_competitor_id="109430")
        attacked=[dict(r) for r in people];attacked[3]["fis_competitor_id"]="109430"
        with self.assertRaises(RegistryConflict):lookup(attacked,sex="L",fis_code="3665018")

    def test_alias_same_event_dedup_keeps_provenance_and_rejects_conflicts(self):
        from cross_country_athlete_registry import group_resolved_results
        a=dict(Sex="M",ID="460",Date="fixture",Event="WC-15F",Place="10",Nation="Russia")
        b=dict(a,ID="314",Nation="Belarus")
        grouped=group_resolved_results([a,b],event_fields=("Date","Event"),result_fields=("Place",))
        self.assertEqual(len(grouped),1);self.assertEqual(grouped[0]["canonical_local_id"],"314");self.assertEqual(grouped[0]["source_rows"],[a,b])
        with self.assertRaises(RegistryConflict):group_resolved_results([a,dict(b,Place="11")],event_fields=("Date","Event"),result_fields=("Place",))

    def test_actual_prediction_consumer_uses_older_bound_person_not_homonym(self):
        class Athlete(tuple):
            fis_competitor_id="109430"
            fis_code="3665018"
        class Scores:
            def to_dict(self, orient):return [dict(ID="1299",Skier="Bound older person",Nation="Belarus",Elo=1450),dict(ID="5002",Skier="Younger homonym",Nation="Russia",Elo=1500)]
        from cross_country_athlete_registry import SEED_FIELDS_WITH_LOCAL_ID
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            with (root/"athlete_registry.csv").open("w",newline="") as f:
                w=csv.DictWriter(f,SEED_FIELDS_WITH_LOCAL_ID);w.writeheader()
                for person in self.people():
                    row={k:"" for k in SEED_FIELDS_WITH_LOCAL_ID};row.update(Name=person["display_name"],Country=person["country"],Sex=person["sex"],LocalID=person["canonical_athlete_id"],FirstSkiSportID=person["canonical_athlete_id"],Birthday=person.get("birthday",""),FIScompetitorID=person.get("fis_competitor_id",""),FIScode=person.get("fis_code",""));w.writerow(row)
            (root/legacy.REGISTRY).write_text("sex,fis_competitor_id,fis_code,canonical_athlete_id\n")
            (root/"fis_identity_aliases.csv").write_text("sex,fis_code,fis_competitor_id,fis_name,canonical_id\n")
            result=legacy.prediction_identity(Athlete(("IVANOVA Ekaterina","Belarus")),Scores(),"ladies",root,"2005-10-24")
            self.assertEqual(result["ID"],"1299");self.assertEqual(result["Skier"],"Bound older person")


class ConfirmedRegistryCompletionTests(unittest.TestCase):
    pairs = [('L','1654','1876','151600','3185305','2013-03-09'),
             ('L','1957','6748','179196','3265002','2015-02-19'),
             ('L','3468','3675046','176087','3675046','2019-12-14'),
             ('L','687','5015','120617','3235029','2009-02-21'),
             ('M','720','565','55138','3180010','1998-01-08')]

    def people(self):
        rows=[]
        for sex,old,current,native,code,day in self.pairs:
            rows += [dict(sex=sex,canonical_athlete_id=current,
                          firstskisport_id='' if current=='3675046' else current,
                          fis_competitor_id=native,fis_code=code,
                          has_A='1',first_recorded_A_date=day),
                     dict(sex=sex,canonical_athlete_id=old,firstskisport_id=old,
                          has_A='1',first_recorded_A_date=day)]
        rows += [dict(sex='M',canonical_athlete_id='3803',fis_competitor_id='64237',fis_code='1212694'),
                 dict(sex='M',canonical_athlete_id='17746'),
                 dict(sex='M',canonical_athlete_id='6290',fis_competitor_id='58046',fis_code='1194361')]
        return rows

    def test_five_original_ids_and_historical_firstski_lookup(self):
        rows=self.people();before=[dict(r) for r in rows]
        for sex,old,current,native,code,day in self.pairs:
            for kind,value in [('canonical_athlete_id',old),('firstskisport_id',old),('canonical_athlete_id',current)]:
                r=lookup(rows,sex=sex,**{kind:value})
                self.assertEqual((r['canonical_athlete_id'],r['first_recorded_A_date']),(current,day))
        self.assertEqual(lookup(rows,sex='L',firstskisport_id='3468')['firstskisport_id'],'')
        self.assertEqual(rows,before)

    def test_alias_upsert_never_invents_firstski_id_for_code_based_canonical(self):
        rows=self.people()
        old=next(dict(r) for r in rows if r['sex']=='L' and r['canonical_athlete_id']=='3468')
        result=upsert(rows,old)
        target=lookup(result,sex='L',canonical_athlete_id='3675046')
        self.assertEqual(target['firstskisport_id'],'')
        self.assertEqual(next(r for r in result if r['sex']=='L' and r['canonical_athlete_id']=='3468'),old)
        self.assertEqual(upsert(result,old),result)

    def test_reviewed_pairs_do_not_merge_provider_peers(self):
        rows=self.people()
        for native,code,current in [('66214','1192906','3803'),('64237','1212694','3803'),
                                    ('55138','1282825','565'),('55138','3180010','565'),
                                    ('58047','1250233','6290'),('58046','1194361','6290')]:
            self.assertEqual(lookup(rows,sex='M',fis_competitor_id=native,fis_code=code)['canonical_athlete_id'],current)
        self.assertEqual(lookup(rows,sex='M',canonical_athlete_id='17746')['canonical_athlete_id'],'17746')
        for native,code in [('66214','1212694'),('64237','1192906'),('55138','999999')]:
            with self.assertRaises(RegistryConflict):lookup(rows,sex='M',fis_competitor_id=native,fis_code=code)
        with self.assertRaises(RegistryConflict):lookup(rows+[dict(sex='M',canonical_athlete_id='999',fis_code='1192906')],sex='M',fis_code='1192906')

    def test_latest_state_uses_date_without_reset_or_input_mutation(self):
        from cross_country_athlete_registry import latest_resolved_state
        for sex,old,current,*_ in self.pairs:
            for latest_id in (old,current):
                other=current if latest_id==old else old
                rows=[dict(ID=other,Date='2019-01-01',Elo=1440),dict(ID=latest_id,Date='2026-01-01',Elo=1512)]
                before=[dict(r) for r in rows]
                self.assertEqual(latest_resolved_state(rows,sex=sex,local_id=old),dict(ID=current,Date='2026-01-01',Elo=1512))
                self.assertEqual(rows,before)
        ordinary=dict(ID=999,Skier='Legacy',Elo=1400)
        self.assertEqual(latest_resolved_state([ordinary],sex='M',local_id='999'),ordinary)
        self.assertIsInstance(latest_resolved_state([ordinary],sex='M',local_id='999')['ID'],int)
        for rows in [[dict(ID='1654',Date='not-a-date',Elo=1400),dict(ID='1876',Date='2026-01-01',Elo=1500)],
                     [dict(ID='1654',Elo=1400),dict(ID='1876',Elo=1500)],
                     [dict(ID='1654',Date='2026-01-01',Elo=1400),dict(ID='1876',Date='2026-01-01',Elo=1500)]]:
            with self.assertRaises(RegistryConflict):latest_resolved_state(rows,sex='L',local_id='1876')

    def test_each_duplicate_same_event_dedup_and_conflict_hold(self):
        from cross_country_athlete_registry import group_resolved_results
        for sex,old,current,*_ in self.pairs:
            a=dict(Sex=sex,ID=old,Date='2020-01-01',Race='same-physical-race',Place='11')
            b=dict(a,ID=current)
            group=group_resolved_results([a,b],event_fields=('Date','Race'),result_fields=('Place',))
            self.assertEqual(len(group),1);self.assertEqual(group[0]['source_rows'],[a,b])
            with self.assertRaises(RegistryConflict):group_resolved_results([a,dict(b,Place='12')],event_fields=('Date','Race'),result_fields=('Place',))

    def test_real_prediction_consumer_uses_latest_existing_alias_state(self):
        class Athlete(tuple):fis_competitor_id='176087';fis_code='3675046'
        class Scores:
            def to_dict(self,orient):return [dict(ID='3468',Date='2020-01-01',Elo=1600),dict(ID='3675046',Date='2026-11-27',Elo=1499)]
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            with (root/legacy.REGISTRY).open('w',newline='') as f:
                w=csv.DictWriter(f,['sex','canonical_athlete_id','fis_competitor_id','fis_code']);w.writeheader()
            with (root/'athlete_registry.csv').open('w',newline='') as f:
                w=csv.DictWriter(f,['sex','canonical_athlete_id','fis_competitor_id','fis_code']);w.writeheader();w.writerow(dict(sex='L',canonical_athlete_id='3675046',fis_competitor_id='176087',fis_code='3675046'))
            (root/'fis_identity_aliases.csv').write_text('sex,fis_code,fis_competitor_id,fis_name,canonical_id\n')
            result=legacy.prediction_identity(Athlete(('Captured','KAZ')),Scores(),'ladies',root,'2026-12-01')
            self.assertEqual(result,dict(ID='3675046',Date='2026-11-27',Elo=1499))

    def test_results_history_keeps_alias_names_and_canonical_latest_metadata(self):
        from cross_country_results_identity import load_history
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);men=root/'men.csv';ladies=root/'ladies.csv'
            men.write_text('ID,Skier,Nation,Date\n')
            ladies.write_text('ID,Skier,Nation,Date\n3468,Earlier Name,Kazakhstan,2019-12-14\n3675046,Current Name,Kazakhstan,2026-11-27\n')
            people,names,by_id=load_history(men,ladies)
            self.assertEqual(set(people),{('L','3675046')});self.assertEqual(people['L','3675046'].name,'Current Name')
            self.assertEqual(by_id['L','3675046'],{'Earlier Name','Current Name'})

    def test_results_history_preserves_opaque_legacy_ids(self):
        from cross_country_results_identity import load_history
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);men=root/'men.csv';ladies=root/'ladies.csv'
            men.write_text('ID,Skier,Nation,Date\nm-valnes,Erik Valnes,Norway,2026-01-01\n')
            ladies.write_text('ID,Skier,Nation,Date\n3468,Earlier Name,Kazakhstan,2019-12-14\n')
            people,names,by_id=load_history(men,ladies)
            self.assertEqual(people['M','m-valnes'].athlete_id,'m-valnes')
            self.assertEqual(set(people),{('M','m-valnes'),('L','3675046')})
            self.assertEqual(by_id['M','m-valnes'],{'Erik Valnes'})

    def test_provider_only_rows_notes_and_idempotence_unchanged(self):
        from cross_country_athlete_registry import _merge_notes
        rows=[provider(flgr_competitor_id='11'),provider(flgr_competitor_id='12')]
        self.assertEqual(canonical_view(rows),[])
        note='user decision and source pointer';self.assertEqual(_merge_notes('old',note,note),'old\n'+note)
        self.assertEqual(upsert(self.people(),dict(self.people()[1])),upsert(upsert(self.people(),dict(self.people()[1])),dict(self.people()[1])))


class IndexedRegistryReconciliationTests(unittest.TestCase):
    def test_large_addition_order_legacy_evidence_and_defensive_copy(self):
        original=dict(sex="M",canonical_athlete_id="900000",fis_competitor_id="900000",fis_code="9000000",evidence="original reviewed witness")
        current=[dict(sex="M",canonical_athlete_id=str(900000+i),fis_competitor_id=str(900000+i),fis_code=str(9000000+i)) for i in range(2500)]
        merged=legacy._reconcile_registry_bindings([original],current)
        self.assertEqual(merged,[original,*current[1:]])
        self.assertEqual(merged[0],original)
        merged[1]['evidence']='caller mutation'
        self.assertNotIn('evidence',current[1])
        conflict=dict(current[1],canonical_athlete_id='999999')
        with self.assertRaises(RegistryConflict):legacy._reconcile_registry_bindings([current[1]],[conflict])

    def test_reviewed_replacement_retains_other_same_person_source_evidence(self):
        current=dict(sex='M',canonical_athlete_id='100',fis_competitor_id='211475',fis_code='3250038')
        unrelated=dict(sex='M',canonical_athlete_id='100',fis_competitor_id='900001',fis_code='9000001',evidence='retain independent legacy alias')
        old=dict(current,fis_code='3420468')
        self.assertEqual(legacy._reconcile_registry_bindings([unrelated,old],[current]),[unrelated,current])


class UserConfirmedFourIdentityTests(unittest.TestCase):
    def people(self):
        return [dict(sex='M',canonical_athlete_id='6438',firstskisport_id='6438',fis_competitor_id='38',fis_code='1149547',display_name='Arnstein Aas',birthday='1972-01-01',country='Norway'),
                dict(sex='M',canonical_athlete_id='286',firstskisport_id='286',fis_competitor_id='45477',fis_code='3480011',display_name='Dmitriy Osinkin',has_A='1',first_recorded_A_date='2001-11-25'),
                dict(sex='M',canonical_athlete_id='401',firstskisport_id='401',display_name='Dmitri Ossinkin',has_A='1',first_recorded_A_date='2001-11-25')]

    def test_arnstein_exact_both_pairs_and_no_cross_pair_or_sex_merge(self):
        people=self.people();before=[dict(x) for x in people]
        for native,code in [('38','1149547'),('1801','1213664')]:
            found=lookup(people,sex='M',fis_competitor_id=native,fis_code=code)
            self.assertEqual((found['canonical_athlete_id'],found['fis_competitor_id'],found['fis_code'],found['birthday']),('6438','38','1149547','1972-01-01'))
        for query in [dict(fis_competitor_id='38',fis_code='1213664'),dict(fis_competitor_id='1801',fis_code='1149547'),dict(fis_competitor_id='1801',canonical_athlete_id='999')]:
            with self.assertRaises(RegistryConflict):lookup(people,sex='M',**query)
        with self.assertRaises(RegistryConflict):lookup(people,sex='L',fis_competitor_id='1801')
        with self.assertRaises(RegistryConflict):lookup(people+[dict(sex='M',canonical_athlete_id='999',fis_competitor_id='1801',fis_code='9999999')],sex='M',fis_code='1213664')
        self.assertEqual(people,before)

    def test_osinkin_legacy_and_canonical_ids_firstski_and_notes_preserved(self):
        people=self.people();old=dict(people[2])
        for field,value in [('canonical_athlete_id','401'),('firstskisport_id','401'),('canonical_athlete_id','286')]:
            found=lookup(people,sex='M',**{field:value})
            self.assertEqual((found['canonical_athlete_id'],found['first_recorded_A_date']),('286','2001-11-25'))
        result=upsert(people,dict(old,notes='retained user decision'))
        self.assertEqual(result[2],old);self.assertEqual(result[1]['firstskisport_id'],'286')
        self.assertEqual(upsert(result,dict(old,notes='retained user decision')),result)

    def test_duplicate_same_event_provenance_and_conflicting_places_hold(self):
        from cross_country_athlete_registry import group_resolved_results
        a=dict(ID='401',Sex='M',Date='2002-11-23',Race='fixture-physical',Place='76',source='legacy-ID-source')
        b=dict(a,ID='286',source='canonical-ID-source')
        groups=group_resolved_results([a,b],event_fields=('Date','Race'),result_fields=('Place',))
        self.assertEqual(len(groups),1);self.assertEqual(groups[0]['canonical_local_id'],'286');self.assertEqual(groups[0]['source_rows'],[a,b])
        with self.assertRaises(RegistryConflict):group_resolved_results([a,dict(b,Place='75')],event_fields=('Date','Race'),result_fields=('Place',))

    def test_real_prediction_consumer_retains_latest_accepted_state_no_reset(self):
        class Athlete(tuple):fis_competitor_id='45477';fis_code='3480011'
        class Scores:
            def to_dict(self,orient):return [dict(ID='401',Date='2002-01-01',Elo=1511),dict(ID='286',Date='2026-01-01',Elo=1422)]
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            with (root/legacy.REGISTRY).open('w',newline='') as f:
                w=csv.DictWriter(f,['sex','canonical_athlete_id','fis_competitor_id','fis_code']);w.writeheader()
            fields=['sex','canonical_athlete_id','fis_competitor_id','fis_code']
            with (root/'athlete_registry.csv').open('w',newline='') as f:
                w=csv.DictWriter(f,fields);w.writeheader();w.writerow({k:self.people()[1].get(k,'') for k in fields})
            (root/'fis_identity_aliases.csv').write_text('sex,fis_code,fis_competitor_id,fis_name,canonical_id\n')
            found=legacy.prediction_identity(Athlete(('Dmitri Ossinkin','Russia')),Scores(),'men',root,'2026-12-01')
            self.assertEqual(found,dict(ID='286',Date='2026-01-01',Elo=1422))
            from cross_country_athlete_registry import latest_resolved_state
            history=[dict(ID='401',Date='2027-01-01',Elo=1511),dict(ID='286',Date='2026-01-01',Elo=1422)]
            self.assertEqual(latest_resolved_state(history,sex='M',local_id='286'),dict(ID='286',Date='2027-01-01',Elo=1511))
            with self.assertRaises(RegistryConflict):latest_resolved_state([history[0],dict(history[1],Date='2027-01-01')],sex='M',local_id='286')

    def test_actual_results_consumer_keeps_arnstein_raw_pairs_single_primary(self):
        import cross_country_results_identity as identities
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'input';root.mkdir();output=Path(tmp)/'output'
            def write(name,rows,fields):
                path=root/name
                with path.open('w',newline='') as f:
                    w=csv.DictWriter(f,fields);w.writeheader();w.writerows(rows)
                return path
            men=write('men.csv',[dict(ID='6438',Skier='Arnstein Aas',Nation='Norway',Date='1993-03-13')],['ID','Skier','Nation','Date']);women=write('ladies.csv',[],['ID','Skier','Nation','Date'])
            fields=['sex','canonical_athlete_id','fis_competitor_id','fis_code'];write(legacy.REGISTRY,[dict(sex='M',canonical_athlete_id='10',fis_competitor_id='900001',fis_code='9000001')],fields)
            write('athlete_registry.csv',[{k:self.people()[0].get(k,'') for k in fields}],fields)
            aliases=write('aliases.csv',[],['sex','fis_code','fis_competitor_id','fis_name','canonical_id'])
            source=write('source.csv',[dict(sex='M',fis_competitor_id=n,fis_code=c,name=name,nation='NOR',date=day) for n,c,name,day in [('1801','1213664','ARNSTEIN Aas','1996-03-16'),('38','1149547','AAS Arnstein','1997-03-15')]],['sex','fis_competitor_id','fis_code','name','nation','date'])
            report=identities.map_identities(results=source,men_chrono=men,ladies_chrono=women,aliases_path=aliases,output_dir=output)
            self.assertEqual(report['status'],'mapped')
            with (output/'mapped_results.csv').open() as f:mapped=list(csv.DictReader(f))
            self.assertEqual([(r['fis_competitor_id'],r['fis_code'],r['canonical_athlete_id']) for r in mapped],[('1801','1213664','6438'),('38','1149547','6438')])
            persisted=[r for r in legacy.read_registry(output/legacy.REGISTRY) if r['canonical_athlete_id']=='6438']
            self.assertEqual(len(persisted),1);self.assertEqual((persisted[0]['fis_competitor_id'],persisted[0]['fis_code']),('38','1149547'))


class ProviderUniverseTests(unittest.TestCase):
    def seed(self, **updates):
        value = dict.fromkeys(__import__('cross_country_athlete_registry').SEED_FIELDS_WITH_LOCAL_ID, '')
        value.update(Name='SOURCE Name', Sex='', Country='', **{'A-tier':'0'}, FIScompetitorID='990001', FIScode='9900001')
        value.update(updates)
        return value

    def test_unknown_scope_roundtrip_and_canonical_exclusion(self):
        source=self.seed(); parsed=from_seed_row(source)
        self.assertEqual(seed_view([parsed]),[source])
        self.assertEqual(canonical_view([parsed]),[])
        self.assertEqual(lookup([parsed],sex='',fis_competitor_id='990001'),parsed)
        for sex in ['M','L']:
            with self.assertRaises(RegistryConflict):lookup([parsed],sex=sex,fis_competitor_id='990001')
        once=upsert([parsed],parsed)
        self.assertEqual(upsert(once,parsed),once)

    def test_unknown_sex_requires_native_no_historical_ids_or_A(self):
        for update in [dict(LocalID='1'),dict(FirstSkiSportID='1'),dict(FIScompetitorID=''),
                       {'A-tier':'1'},dict(FirstrecordedAdate='2020-01-01'),dict(Sex='X')]:
            with self.subTest(update=update),self.assertRaises(ValueError):from_seed_row(self.seed(**update))
        with self.assertRaises(ValueError):
            validate_rows([dict(sex='',fis_competitor_id='990001',has_A='0',first_A_date='2020-01-01')])

    def test_nullable_country_only_A0_provider_native(self):
        from_seed_row(self.seed(Sex='L'))
        for update in [dict(Sex='M',LocalID='1'),dict(Sex='M',FirstSkiSportID='1'),dict(Sex='M',**{'A-tier':'1'})]:
            with self.subTest(update=update),self.assertRaises(ValueError):from_seed_row(self.seed(**update))
        with self.assertRaises(ValueError):from_seed_row(self.seed(Name=''))

    def test_provider_ids_remain_global_not_gender_allocations(self):
        a=from_seed_row(self.seed());b=from_seed_row(self.seed(Sex='L'))
        with self.assertRaises(RegistryConflict):validate_rows([a,b])
        with self.assertRaises(RegistryConflict):upsert([a],b)
        from cross_country_athlete_registry import resolve_local_id
        with self.assertRaises(ValueError):resolve_local_id('1',sex='')


class ProviderRecordLinkTests(unittest.TestCase):
    def pair(self, *, local=True, names=True):
        import cross_country_athlete_registry as r
        target=dict(sex='L',display_name='Anastasia Ablyaeva',country='Russia',birthday='1995-01-01',
                    canonical_athlete_id='5750' if local else '',firstskisport_id='5750' if local else '',
                    fis_competitor_id='990010',fis_code='3489991',flgr_competitor_id='',has_A='1' if local else '0',
                    first_recorded_A_date='2015-01-01' if local else '',other_names='["Stored alias"]' if names else '',notes='target retained')
        link=dict(source_kind='flgr_competitor_id',source_id='201972',target_kind='canonical_athlete_id' if local else 'fis_competitor_id',target_id='5750' if local else '990010',fis_competitor_id='990010',fis_code='3489991',method='source_corrob',evidence='does/not/need/to/exist.json#201972')
        source=dict(sex='L',display_name='АБЛЯЕВА Анастасия',country='RU',birthday='',canonical_athlete_id='',firstskisport_id='',fis_competitor_id='',fis_code='',flgr_competitor_id='201972',has_A='0',first_recorded_A_date='',other_names=json.dumps(['Raw name alias',{'record_link':link}]),notes='source retained')
        return [target,source],link

    def test_local_provider_link_both_keys_same_existing_identity(self):
        import cross_country_athlete_registry as r
        rows,_=self.pair();r.validate_rows(rows)
        a=r.lookup(rows,sex='L',flgr_competitor_id='201972');b=r.lookup(rows,sex='L',fis_competitor_id='990010',fis_code='3489991')
        self.assertEqual(a,b);self.assertEqual(a['canonical_athlete_id'],'5750');self.assertEqual(a['first_recorded_A_date'],'2015-01-01');self.assertEqual(rows[0]['flgr_competitor_id'],'')
        self.assertEqual(r.canonical_view(rows),[a]);self.assertEqual(r.resolved_records(rows),[a]);self.assertEqual(r.name_aliases(rows[1]),['Raw name alias'])
        self.assertEqual(json.loads(a['other_names']),['Stored alias'])

    def test_provider_only_link_never_leaks_canonical_or_A(self):
        import cross_country_athlete_registry as r
        rows,_=self.pair(local=False);found=r.lookup(rows,sex='L',flgr_competitor_id='201972');self.assertEqual(found['canonical_athlete_id'],'');self.assertEqual(found['firstskisport_id'],'');self.assertEqual(found['has_A'],'0');self.assertEqual(r.canonical_view(rows),[]);self.assertEqual(len(r.resolved_records(rows)),1)

    def test_mixed_alias_seed_roundtrip_and_raw_upsert_idempotent(self):
        import cross_country_athlete_registry as r
        rows,_=self.pair();rows=[dict(x,_seed_explicit_local_id='1') for x in rows];seed=r.seed_view(rows);self.assertEqual([r.from_seed_row(x) for x in seed],rows);self.assertEqual(r.name_aliases(seed[1]),['Raw name alias'])
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'athlete_registry.csv'
            with path.open('w',newline='') as f:
                w=csv.DictWriter(f,r.SEED_FIELDS_WITH_LOCAL_ID);w.writeheader();w.writerows(seed)
            self.assertEqual(r.load_registry(path),rows)
        once=r.upsert(rows,rows[1]);twice=r.upsert(once,rows[1]);self.assertEqual(once,twice);self.assertEqual(once[0],rows[0]);self.assertEqual(json.loads(once[1]['other_names']),json.loads(rows[1]['other_names']));self.assertEqual(len(json.loads(once[1]['other_names'])),2)
        changed=r.upsert(rows,dict(rows[1],other_names='["New name alias"]'));self.assertEqual(len(json.loads(changed[1]['other_names'])),3);self.assertEqual(r.name_aliases(changed[1]),['Raw name alias','New name alias'])

    def test_resolved_upsert_does_not_duplicate_scalar_or_allocate_person(self):
        import cross_country_athlete_registry as r
        rows,_=self.pair(local=False);view=r.lookup(rows,sex='L',flgr_competitor_id='201972');changed=r.upsert(rows,dict(view,canonical_athlete_id='6000',firstskisport_id='6000'))
        self.assertEqual(len(changed),2);self.assertEqual(changed[0]['canonical_athlete_id'],'6000');self.assertEqual(changed[0]['flgr_competitor_id'],'');self.assertEqual(changed[1],rows[1]);self.assertEqual(r.lookup(changed,sex='L',flgr_competitor_id='201972')['canonical_athlete_id'],'6000')

    def test_malformed_and_wrong_source_authority_reject(self):
        import cross_country_athlete_registry as r
        rows,link=self.pair()
        badlinks=[dict(link,source_kind='fis_code'),dict(link,target_kind='fis_code'),dict(link,source_id='999'),dict(link,method='guessed'),dict(link,extra='unknown')]
        for bad in badlinks:
            with self.subTest(bad=bad),self.assertRaises(ValueError):r.validate_rows([rows[0],dict(rows[1],other_names=json.dumps([{'record_link':bad}]))])
        for changes in [dict(sex=''),dict(sex='M'),dict(sector='AL'),dict(canonical_athlete_id='123'),dict(firstskisport_id='123'),dict(fis_competitor_id='123'),dict(fis_code='123'),dict(has_A='1'),dict(first_recorded_A_date='2020-01-01')]:
            with self.subTest(changes=changes),self.assertRaises(ValueError):r.validate_rows([rows[0],dict(rows[1],**changes)])
        with self.assertRaises(ValueError):r.validate_rows([rows[0],dict(rows[1],other_names='[{"unknown":{}}]')])

    def test_missing_wrong_pair_cycle_and_peer_targets_reject(self):
        import cross_country_athlete_registry as r
        rows,link=self.pair()
        for bad in [dict(link,target_id='9999'),dict(link,fis_code='3489992'),dict(link,fis_competitor_id='123'),dict(link,target_kind='flgr_competitor_id',target_id='201972')]:
            with self.subTest(bad=bad),self.assertRaises(ValueError):r.validate_rows([rows[0],dict(rows[1],other_names=json.dumps([{'record_link':bad}]))])
        with self.assertRaises(ValueError):r.validate_rows([dict(rows[0],flgr_competitor_id='999'),rows[1]])
        second=dict(rows[1],flgr_competitor_id='201973',other_names=json.dumps([{'record_link':dict(link,source_id='201973')}]))
        with self.assertRaises(ValueError):r.validate_rows([*rows,second])
        with self.assertRaises(ValueError):r.validate_rows([rows[0],dict(rows[1],other_names=json.dumps([{'record_link':link},{'record_link':link}]))])

    def test_query_conjunction_wrong_sex_pair_or_source_holds(self):
        import cross_country_athlete_registry as r
        rows,_=self.pair()
        for query in [dict(sex='M',flgr_competitor_id='201972'),dict(sex='L',flgr_competitor_id='201972',fis_code='123'),dict(sex='L',flgr_competitor_id='201972',fis_competitor_id='123'),dict(sex='L',flgr_competitor_id='201972',canonical_athlete_id='123')]:
            with self.subTest(query=query),self.assertRaises(ValueError):r.lookup(rows,**query)
        self.assertEqual(r.lookup(rows,sex='L',flgr_competitor_id='201972',fis_code='3489991')['canonical_athlete_id'],'5750')
        self.assertIsNone(r.lookup(rows,sex='L',flgr_competitor_id='999'))

    def test_local_alias_target_resolves_existing_canonical(self):
        import cross_country_athlete_registry as r
        rows,link=self.pair();rows[0].update(sex='M',canonical_athlete_id='286',firstskisport_id='286');rows[1]['sex']='M';link.update(target_id='401');rows[1]['other_names']=json.dumps([{'record_link':link}])
        legacyrow=dict(sex='M',canonical_athlete_id='401',firstskisport_id='401',has_A='1',first_recorded_A_date='2001-11-25')
        self.assertEqual(r.lookup([*rows,legacyrow],sex='M',flgr_competitor_id='201972')['canonical_athlete_id'],'286')
        with self.assertRaises(ValueError):r.validate_rows([rows[1],legacyrow])

    def test_actual_prediction_and_results_consumers_preserve_accepted_state(self):
        import cross_country_athlete_registry as r
        import cross_country_results_identity as results
        class Athlete(tuple):
            fis_code='3489991';fis_competitor_id='990010'
        class Scores:
            def to_dict(self,orient):
                assert orient=='records';return [{'ID':'5750','Date':'2026-01-01','Elo':1422}]
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/"input";root.mkdir();output=Path(tmp)/"output";rows,_=self.pair();rows=[dict(x,_seed_explicit_local_id='1') for x in rows]
            def write(path,records,fields):
                with path.open('w',newline='') as f:w=csv.DictWriter(f,fields);w.writeheader();w.writerows(records)
            write(root/'athlete_registry.csv',r.seed_view(rows),r.SEED_FIELDS_WITH_LOCAL_ID)
            write(root/legacy.REGISTRY,[],['sex','canonical_athlete_id','fis_competitor_id','fis_code'])
            write(root/'fis_identity_aliases.csv',[],['sex','fis_code','fis_competitor_id','fis_name','canonical_id'])
            found=legacy.prediction_identity(Athlete(('Anastasia Ablyaeva','Russia')),Scores(),'ladies',root,'2026-12-01');self.assertEqual(found,dict(ID='5750',Date='2026-01-01',Elo=1422))
            men=root/'men.csv';women=root/'ladies.csv';write(men,[],['ID','Skier','Nation','Date']);write(women,[dict(ID='5750',Skier='Anastasia Ablyaeva',Nation='Russia',Date='2026-01-01')],['ID','Skier','Nation','Date'])
            src=root/'source.csv';write(src,[dict(sex='L',fis_competitor_id='990010',fis_code='3489991',name='Anastasia Ablyaeva',nation='RUS',date='2026-12-01')],['sex','fis_competitor_id','fis_code','name','nation','date'])
            report=results.map_identities(results=src,men_chrono=men,ladies_chrono=women,aliases_path=root/'fis_identity_aliases.csv',output_dir=output);self.assertEqual(report['status'],'mapped')
            with (output/'mapped_results.csv').open() as f:mapped=list(csv.DictReader(f))
            self.assertEqual(mapped[0]['canonical_athlete_id'],'5750');self.assertEqual(len(legacy.read_registry(root/legacy.REGISTRY)),1)


    def test_two_provider_starts_resolve_once_and_conflicting_places_hold(self):
        import cross_country_athlete_registry as r
        rows,_=self.pair();starts=[]
        for query in [dict(flgr_competitor_id='201972'),dict(fis_competitor_id='990010',fis_code='3489991')]:
            found=r.lookup(rows,sex='L',**query);starts.append(dict(ID=found['canonical_athlete_id'],Sex='L',Date='2026-12-01',Race='same-physical-race',Place='1',source=query))
        grouped=r.group_resolved_results(starts,event_fields=['Date','Race'],result_fields=['Place']);self.assertEqual(len(grouped),1);self.assertEqual(len(grouped[0]['source_rows']),2)
        with self.assertRaises(RegistryConflict):r.group_resolved_results([starts[0],dict(starts[1],Place='2')],event_fields=['Date','Race'],result_fields=['Place'])


class ComposedProviderLinksTests(unittest.TestCase):
    def pair(self):
        import cross_country_athlete_registry as r
        rows, link = ProviderRecordLinkTests().pair()
        target, flgr = rows
        fis = dict(target, canonical_athlete_id='', firstskisport_id='', has_A='0', first_recorded_A_date='', other_names='', notes='FIS raw retained')
        target = dict(target, fis_competitor_id='', fis_code='')
        fislink = dict(link, source_kind='fis_competitor_id', source_id='990010')
        fis['other_names'] = json.dumps(['FIS source spelling', {'record_link':fislink}])
        return [target, flgr, fis], link

    def test_three_raw_records_compose_before_canonical_filter_and_all_queries(self):
        import cross_country_athlete_registry as r
        rows,_=self.pair();before=[dict(x) for x in rows]
        for query in [dict(canonical_athlete_id='5750'),dict(firstskisport_id='5750'),dict(flgr_competitor_id='201972'),dict(fis_competitor_id='990010'),dict(fis_code='3489991'),dict(canonical_athlete_id='5750',fis_competitor_id='990010',fis_code='3489991',flgr_competitor_id='201972')]:
            found=r.lookup(rows,sex='L',**query);self.assertEqual(found['canonical_athlete_id'],'5750');self.assertEqual(found['fis_code'],'3489991');self.assertEqual(found['flgr_competitor_id'],'201972')
        self.assertEqual(r.canonical_view(rows),[found]);self.assertEqual(r.resolved_records(rows),[found]);self.assertEqual(rows,before)
        for query in [dict(sex='M',fis_code='3489991'),dict(sex='L',flgr_competitor_id='201972',fis_code='99'),dict(sex='L',fis_competitor_id='990010',canonical_athlete_id='99')]:
            with self.assertRaises(ValueError):r.lookup(rows,**query)

    def test_all_joined_keys_are_readonly_across_twice_upsert_and_exports(self):
        import cross_country_athlete_registry as r
        rows,_=self.pair();rows=[dict(x,_seed_explicit_local_id='1') for x in rows];view=r.lookup(rows,sex='L',fis_code='3489991');once=r.upsert(rows,dict(view,notes='new explained note'));twice=r.upsert(once,r.lookup(once,sex='L',flgr_competitor_id='201972'))
        self.assertEqual(once,twice);self.assertEqual(once[1:],rows[1:]);self.assertEqual(tuple(once[0][f] for f in ['fis_competitor_id','fis_code','flgr_competitor_id']),('','',''));self.assertEqual([r.from_seed_row(x) for x in r.seed_view(once)],once)
        for i,source in enumerate(rows[1:],1):
            first=r.upsert(rows,source);second=r.upsert(first,source);self.assertEqual(first,second)
            self.assertEqual(json.loads(second[i]['other_names']),json.loads(source['other_names']))
            self.assertEqual([x for j,x in enumerate(second) if j!=i],[x for j,x in enumerate(rows) if j!=i])
        self.assertEqual(r.name_aliases(rows[2]),['FIS source spelling'])

    def test_native_only_link_has_no_fake_FIS_or_canonical_binding(self):
        import cross_country_athlete_registry as r
        rows,link=self.pair();rows=rows[:2];link=dict(link,fis_competitor_id='',fis_code='');rows[1]['other_names']=json.dumps(['old raw spelling',{'record_link':link}]);found=r.lookup(rows,sex='L',flgr_competitor_id='201972');self.assertEqual(found['canonical_athlete_id'],'5750');self.assertEqual(found['fis_code'],'');self.assertEqual(r.canonical_view(rows),[])
        with self.assertRaises(ValueError):r.lookup(rows,sex='L',flgr_competitor_id='201972',fis_code='99')
        rows[0]['fis_code']='3489991'
        with self.assertRaises(ValueError):r.validate_rows(rows)

    def test_same_kind_peer_partial_preimage_missing_target_and_chain_reject(self):
        import cross_country_athlete_registry as r
        rows,link=self.pair()
        for changed in [dict(link,fis_code=''),dict(link,fis_competitor_id='99'),dict(link,target_id='99')]:
            bad=[dict(x) for x in rows];bad[1]['other_names']=json.dumps([{'record_link':changed}])
            with self.assertRaises(ValueError):r.validate_rows(bad)
        peer=dict(rows[2],fis_competitor_id='990011',fis_code='3489992',other_names=json.dumps([{'record_link':dict(link,source_kind='fis_competitor_id',source_id='990011',fis_competitor_id='990011',fis_code='3489992')}]))
        with self.assertRaises(ValueError):r.validate_rows([*rows,peer])
        chain=[dict(x) for x in rows];chain[1]['other_names']=json.dumps([{'record_link':dict(link,target_kind='fis_competitor_id',target_id='990010')}])
        with self.assertRaises(ValueError):r.validate_rows(chain)
        conflict=[dict(x) for x in rows];conflict[0]['flgr_competitor_id']='999'
        with self.assertRaises(ValueError):r.validate_rows(conflict)

    def test_composed_actual_prediction_and_results_pipeline(self):
        ProviderRecordLinkTests.test_actual_prediction_and_results_consumers_preserve_accepted_state(self)

    def test_candidate_duplicates_select_latest_either_component_and_conflict_hold(self):
        import cross_country_athlete_registry as r
        for old,new,newer in [('-110791','22621','22621'),('-366506','17411','-366506')]:
            states=[dict(ID=i,Date='2026-03-17' if i==newer else '2022-01-07',sentinel='latest' if i==newer else 'older') for i in [old,new]];before=[dict(x) for x in states]
            for query in [old,new]:self.assertEqual(r.latest_resolved_state(states,sex='M',local_id=query),dict(ID=new,Date='2026-03-17',sentinel='latest'))
            self.assertEqual(states,before);self.assertIsNone(r.latest_resolved_state([],sex='M',local_id=new))
            with self.assertRaises(RegistryConflict):r.latest_resolved_state([dict(states[0],Date='2026-03-17'),dict(states[1],Date='2026-03-17')],sex='M',local_id=new)
            results=[dict(ID=i,Sex='M',Date='2026-01-01',Race='physical',Place='11') for i in [old,new]];g=r.group_resolved_results(results,event_fields=['Date','Race'],result_fields=['Place']);self.assertEqual(len(g),1);self.assertEqual(g[0]['source_rows'],results)
            with self.assertRaises(RegistryConflict):r.group_resolved_results([results[0],dict(results[1],Place='12')],event_fields=['Date','Race'],result_fields=['Place'])


class MaterialUserDecisionTests(unittest.TestCase):
    def records(self):
        def row(**kw):
            base=dict(sex='M',display_name='Kirill Oputin',country='Russia',birthday='2007-01-01',canonical_athlete_id='',firstskisport_id='',fis_competitor_id='',fis_code='',flgr_competitor_id='',has_A='0',first_recorded_A_date='',other_names='',notes='retained')
            return dict(base,**kw)
        primary=row(canonical_athlete_id='-111543',fis_competitor_id='310922',fis_code='3484983')
        historical=row(display_name='BELTYUKOV Kirill',birthday='2003-01-01',fis_competitor_id='266922',fis_code='3484938',flgr_competitor_id='108564')
        source=row(display_name='ОПУТИН Кирилл',birthday='',flgr_competitor_id='111543')
        for item,kind,native in [(historical,'fis_competitor_id','266922'),(source,'flgr_competitor_id','111543')]:
            item['other_names']=json.dumps([{'record_link':dict(source_kind=kind,source_id=native,target_kind='canonical_athlete_id',target_id='-111543',fis_competitor_id='266922',fis_code='3484938',method='user_reviewed',evidence='USER-DECISIONS.json#Oputin-Beltyukov')}])
        return [primary,historical,source]

    def test_both_FIS_pairs_and_FLGR_keys_resolve_preserved_primary(self):
        import cross_country_athlete_registry as r
        rows=self.records();before=[dict(x) for x in rows]
        for query in [dict(fis_competitor_id='266922',fis_code='3484938'),dict(fis_competitor_id='310922',fis_code='3484983'),dict(flgr_competitor_id='111543'),dict(flgr_competitor_id='108564')]:
            view=r.lookup(rows,sex='M',**query);self.assertEqual(view['canonical_athlete_id'],'-111543');self.assertEqual((view['fis_competitor_id'],view['fis_code'],view['flgr_competitor_id']),('310922','3484983','111543'));self.assertEqual(view['birthday'],'2007-01-01')
        self.assertEqual(rows,before);self.assertEqual(len(r.resolved_records(rows)),1);self.assertEqual(r.canonical_view(rows),[view]);self.assertEqual(rows[1]['birthday'],'2003-01-01');self.assertEqual(rows[1]['flgr_competitor_id'],'108564')

    def test_no_mixed_pairs_unknown_companions_or_sex_bypass(self):
        import cross_country_athlete_registry as r
        rows=self.records()
        for query in [dict(sex='M',fis_competitor_id='310922',fis_code='3484938'),dict(sex='M',fis_competitor_id='266922',fis_code='3484983'),dict(sex='L',fis_competitor_id='266922'),dict(sex='M',flgr_competitor_id='999',fis_code='3484983')]:
            with self.assertRaises(ValueError):r.lookup(rows,**query)
        for change in [dict(flgr_competitor_id='108565'),dict(sex='L')]:
            bad=[dict(x) for x in rows];bad[1].update(change)
            with self.assertRaises(ValueError):r.validate_rows(bad)
        bad=[dict(x) for x in rows];unreviewed=json.loads(bad[1]['other_names'])[0]['record_link'];unreviewed['method']='source_corrob';bad[1]['other_names']=json.dumps([{'record_link':unreviewed}])
        with self.assertRaises(ValueError):r.validate_rows(bad)
        bad=[dict(x) for x in rows];link=json.loads(bad[1]['other_names'])[0]['record_link'];link['fis_code']='3484939';bad[1]['fis_code']='3484939';bad[1]['other_names']=json.dumps([{'record_link':link}])
        with self.assertRaises(ValueError):r.validate_rows(bad)

    def test_upsert_preserves_all_primary_and_raw_peer_scalars(self):
        import cross_country_athlete_registry as r
        rows=self.records();view=r.lookup(rows,sex='M',flgr_competitor_id='108564');once=r.upsert(rows,dict(view,notes='reviewed new note'));twice=r.upsert(once,r.lookup(once,sex='M',fis_competitor_id='266922',fis_code='3484938'))
        self.assertEqual(once,twice);self.assertEqual(once[1:],rows[1:]);self.assertEqual((once[0]['fis_competitor_id'],once[0]['fis_code'],once[0]['flgr_competitor_id']),('310922','3484983',''));seed=r.seed_view([dict(x,_seed_explicit_local_id='1') for x in once]);self.assertEqual(seed[1]['FLGRID'],'108564');self.assertEqual(seed[1]['FIScompetitorID'],'266922')

    def test_explicit_female_records_keep_normal_wrong_sex_rejection(self):
        import cross_country_athlete_registry as r
        for flgr,native,code in [('204072','215563','3483314'),('107951','208004','3486762'),('110494','245884','3487349')]:
            pair,link=ProviderRecordLinkTests().pair(local=False);pair[0].update(fis_competitor_id=native,fis_code=code,sex='L');pair[1].update(flgr_competitor_id=flgr,sex='L',notes='source sex=M; user_reviewed female=L');link.update(source_id=flgr,target_id=native,fis_competitor_id=native,fis_code=code,method='user_reviewed');pair[1]['other_names']=json.dumps([{'record_link':link}]);self.assertEqual(r.lookup(pair,sex='L',flgr_competitor_id=flgr)['fis_competitor_id'],native)
            with self.assertRaises(ValueError):r.lookup(pair,sex='M',fis_competitor_id=native)
            self.assertEqual(r.canonical_view(pair),[])

    def test_reviewed_provider_keys_dedup_same_event_but_hold_place_conflict(self):
        import cross_country_athlete_registry as r
        rows=self.records();starts=[]
        for query in [dict(flgr_competitor_id='108564'),dict(flgr_competitor_id='111543'),dict(fis_competitor_id='266922',fis_code='3484938')]:
            actor=r.lookup(rows,sex='M',**query);starts.append(dict(ID=actor['canonical_athlete_id'],Sex='M',Date='2026-01-01',Race='exact-physical',Place='11',source=query))
        groups=r.group_resolved_results(starts,event_fields=['Date','Race'],result_fields=['Place']);self.assertEqual(len(groups),1);self.assertEqual(len(groups[0]['source_rows']),3)
        with self.assertRaises(RegistryConflict):r.group_resolved_results([starts[0],dict(starts[1],Place='12')],event_fields=['Date','Race'],result_fields=['Place'])

    def test_actual_prediction_and_results_consumers_accept_reviewed_secondary_pair(self):
        import cross_country_athlete_registry as r
        import cross_country_results_identity as results
        class Athlete(tuple):fis_code='3484938';fis_competitor_id='266922'
        class Scores:
            def to_dict(self,orient):return [dict(ID='-111543',Date='2026-01-01',Elo=1422)]
        def write(path,records,fields):
            with path.open('w',newline='') as f:w=csv.DictWriter(f,fields);w.writeheader();w.writerows(records)
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'input';root.mkdir();write(root/'athlete_registry.csv',r.seed_view([dict(x,_seed_explicit_local_id='1') for x in self.records()]),r.SEED_FIELDS_WITH_LOCAL_ID);write(root/legacy.REGISTRY,[],['sex','canonical_athlete_id','fis_competitor_id','fis_code']);write(root/'fis_identity_aliases.csv',[],['sex','fis_code','fis_competitor_id','fis_name','canonical_id'])
            self.assertEqual(legacy.prediction_identity(Athlete(('BELTYUKOV Kirill','Russia')),Scores(),'men',root,'2026-12-01'),dict(ID='-111543',Date='2026-01-01',Elo=1422))
            write(root/'men.csv',[dict(ID='-111543',Skier='Kirill Oputin',Nation='Russia',Date='2026-01-01')],['ID','Skier','Nation','Date']);write(root/'ladies.csv',[],['ID','Skier','Nation','Date']);write(root/'source.csv',[dict(sex='M',fis_competitor_id='266922',fis_code='3484938',name='BELTYUKOV Kirill',nation='RUS',date='2026-12-01')],['sex','fis_competitor_id','fis_code','name','nation','date'])
            report=results.map_identities(results=root/'source.csv',men_chrono=root/'men.csv',ladies_chrono=root/'ladies.csv',aliases_path=root/'fis_identity_aliases.csv',output_dir=Path(tmp)/'mapped');self.assertEqual(report['status'],'mapped')
            with (Path(tmp)/'mapped/mapped_results.csv').open() as f:self.assertEqual(next(csv.DictReader(f))['canonical_athlete_id'],'-111543')


class ExplicitSportRegistryTests(unittest.TestCase):
    def seed(self, **updates):
        import cross_country_athlete_registry as r
        result = {k: '' for k in r.SEED_FIELDS_WITH_LOCAL_ID}
        result.update(Name='Source Name', Country='Norway', Sex='M', LocalID='10',
                      FIScompetitorID='123', FIScode='3000001', Aliases='["Raw Name"]')
        result.update(updates)
        return result

    def test_explicit_scope_same_numbers_are_not_cross_sport_identity(self):
        import cross_country_athlete_registry as r
        rows = [r.from_seed_row(self.seed(), sector=sector) for sector in ('CC','JP','NK','AL')]
        r.validate_rows(rows)
        for sector in ('CC','JP','NK','AL'):
            self.assertEqual(r.lookup(rows,sector=sector,sex='M',fis_competitor_id='123'),rows[('CC','JP','NK','AL').index(sector)])
            self.assertEqual(r.seed_view(rows,sector=sector),[self.seed()])
            self.assertEqual(len(r.canonical_view(rows,sector=sector)),1)
        with self.assertRaises(r.RegistryConflict):
            r.lookup(rows,sector='JP',sex='L',fis_code='3000001')
        # Old dictionaries and default CC export receive no new sector/IBU cells.
        self.assertNotIn('sector',rows[0]);self.assertNotIn('ibu_id',rows[0])
        self.assertEqual(r.seed_view(rows),[self.seed()])

    def test_signed_alpine_code_is_explicit_lexical_provider_only(self):
        import cross_country_athlete_registry as r
        seed=self.seed(LocalID='',FirstSkiSportID='',FIScode='-001',**{'A-tier':'0'})
        value=r.from_seed_row(seed,sector='AL');self.assertEqual(value['fis_code'],'-001')
        self.assertEqual(r.canonical_view([value],sector='AL'),[])
        self.assertEqual(r.seed_view([value],sector='AL'),[seed])
        for sector in ('CC','JP','NK'):
            with self.assertRaises(ValueError):r.from_seed_row(seed,sector=sector)

    def test_unknown_provider_sex_does_not_become_local_or_canonical(self):
        import cross_country_athlete_registry as r
        seed=self.seed(Sex='',Country='',LocalID='',**{'A-tier':'0'})
        value=r.from_seed_row(seed,sector='JP')
        self.assertEqual(r.canonical_view([value],sector='JP'),[])
        for sex in ('M','L'):
            with self.assertRaises(r.RegistryConflict):r.lookup([value],sex=sex,sector='JP',fis_competitor_id='123')
        for updates in ({'LocalID':'10'},{'FirstSkiSportID':'10'},{'A-tier':'1'},{'FirstrecordedAdate':'2026-01-01'}):
            with self.assertRaises(ValueError):r.from_seed_row(dict(seed,**updates),sector='JP')

    def test_ibu_native_is_distinct_and_roundtrips_without_fis_inference(self):
        import cross_country_athlete_registry as r
        seed=self.seed(FIScompetitorID='',FIScode='');seed['IBUId']='BTNOR10000000001'
        value=r.from_seed_row(seed,sector='IBU')
        self.assertEqual(r.seed_view([value],sector='IBU'),[seed])
        self.assertEqual(r.lookup([value],sex='M',sector='IBU',ibu_id=seed['IBUId']),value)
        self.assertEqual(r.lookup([value],sex='M',sector='JP',canonical_athlete_id='10'),None)
        self.assertEqual(r.upsert([value],seed,sector='IBU'),[value])
        self.assertEqual(r.canonical_view([value],sector='IBU'),[value])
        for changes in ({'FIScompetitorID':'123'},{'FIScode':'3001'},{'IBUId':'invalid\nIBU'}):
            with self.assertRaises(ValueError):r.from_seed_row(dict(seed,**changes),sector='IBU')
        opaque=dict(seed,IBUId=' BT-CZE-M-SRERAD ')
        self.assertEqual(r.from_seed_row(opaque,sector='IBU')['ibu_id'],opaque['IBUId'])
        with self.assertRaises(ValueError):r.from_seed_row(self.seed(),sector='IBU')

    def test_load_upsert_native_view_and_latest_state_do_not_allocate_or_reset(self):
        import cross_country_athlete_registry as r
        from pathlib import Path
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'registry.csv';rows=[self.seed(),self.seed(Name='Unbound',LocalID='11',FIScompetitorID='',FIScode=''),self.seed(Name='Provider',LocalID='',FIScompetitorID='456',FIScode='7001',**{'A-tier':'0'})]
            with p.open('w',newline='') as f:w=csv.DictWriter(f,r.SEED_FIELDS_WITH_LOCAL_ID);w.writeheader();w.writerows(rows)
            loaded=r.load_registry(p,sector='NK');self.assertEqual(r.seed_view(loaded,sector='NK'),rows)
            self.assertEqual(set(r.load_provider_bindings(p,sector='NK')),{'123'})
            once=r.upsert(loaded,self.seed(notes='source=fixture'),sector='NK')
            self.assertEqual(r.upsert(once,self.seed(notes='source=fixture'),sector='NK'),once)
            states=[dict(ID='10',Sex='M',Date='2026-01-01',Elo=1422)]
            self.assertEqual(r.latest_resolved_state(states,sex='M',local_id='10',sector='NK'),states[0])
            self.assertIsNone(r.latest_resolved_state(states,sex='M',local_id='11',sector='NK'))
            with self.assertRaises(r.RegistryConflict):r.upsert(loaded,self.seed(FIScode='999'),sector='NK')


    def test_export_header_choice_is_scoped_not_other_sport_side_effect(self):
        import cross_country_athlete_registry as r
        old = self.seed();old.pop('LocalID');old['FirstSkiSportID']='10'
        cc=r.from_seed_row(old)
        jp=r.from_seed_row(self.seed(),sector='JP')
        self.assertEqual(r.seed_view([cc,jp]),[old])
        self.assertEqual(r.seed_view([cc,jp],sector='JP'),[self.seed()])


if __name__ == '__main__':
    unittest.main()
