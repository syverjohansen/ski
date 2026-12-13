import csv
import tempfile
import unittest
from pathlib import Path

import sys

# The fixture writer uses the same sibling registry module as the consumer.
_SHARED_REGISTRY = Path(__file__).resolve().parents[2] / "ski" / "polars"
if str(_SHARED_REGISTRY) not in sys.path:
    sys.path.insert(0, str(_SHARED_REGISTRY))

from alpine_results_identity import IdentityError, map_identities, normalized_name


def write_csv(path: Path, fields: list[str], rows: list[dict[str, object]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


class AlpineResultsIdentityTest(unittest.TestCase):
    def test_normalization_ignores_name_order_and_diacritics(self) -> None:
        self.assertEqual(normalized_name("AICHER Emma"), normalized_name("Emma Aicher"))
        self.assertEqual(normalized_name("Lenz Hächler"), ("hachler", "lenz"))

    def test_maps_unique_name_and_reviewed_alias(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sources = root / "sources"
            sources.mkdir()
            men = sources / "men.csv"
            ladies = sources / "ladies.csv"
            results = sources / "results.csv"
            aliases = sources / "aliases.csv"
            history_fields = ["Date", "ID", "Skier", "Nation"]
            write_csv(men, history_fields, [])
            write_csv(
                ladies,
                history_fields,
                [
                    {"Date": "2026-05-01", "ID": 4194, "Skier": "Emma Aicher", "Nation": "Germany"},
                    {"Date": "2026-05-01", "ID": 28, "Skier": "Lena Dürr", "Nation": "Germany"},
                ],
            )
            result_fields = ["date", "sex", "fis_competitor_id", "fis_code", "name", "nation"]
            write_csv(
                results,
                result_fields,
                [
                    {"date": "2026-10-24", "sex": "L", "fis_competitor_id": 237841, "fis_code": 507168, "name": "AICHER Emma", "nation": "GER"},
                    {"date": "2026-10-24", "sex": "L", "fis_competitor_id": 126526, "fis_code": 206355, "name": "DUERR Lena", "nation": "GER"},
                ],
            )
            alias_fields = ["sex", "fis_competitor_id", "fis_code", "fis_name", "canonical_id", "canonical_name"]
            write_csv(
                aliases,
                alias_fields,
                [{"sex": "L", "fis_competitor_id": 126526, "fis_code": 206355, "fis_name": "DUERR Lena", "canonical_id": 28, "canonical_name": "Lena Dürr"}],
            )
            report = map_identities(
                results=results,
                men_chrono=men,
                ladies_chrono=ladies,
                aliases_path=aliases,
                output_dir=root / "output",
            )
            self.assertEqual(report["result_rows"], 2)
            self.assertEqual(
                report["match_methods"],
                {"reviewed_alias": 1, "unique_normalized_name": 1},
            )
            with (root / "output" / "mapped_results.csv").open(
                newline="", encoding="utf-8"
            ) as handle:
                mapped = list(csv.DictReader(handle))
            self.assertEqual(
                [row["canonical_athlete_id"] for row in mapped], ["4194", "28"]
            )

    def test_historical_identity_uses_existing_id_without_creating_an_accepted_rating(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sources = root / "sources"; sources.mkdir()
            fields = ["Date", "ID", "Skier", "Nation"]
            write_csv(sources / "men.csv", fields, [])
            write_csv(sources / "ladies.csv", fields, [])
            write_csv(sources / "men-reference.csv", fields, [{"Date": "2026-01-01", "ID": 6335, "Skier": "Justin Bigatel", "Nation": "USA"}])
            write_csv(sources / "ladies-reference.csv", fields, [])
            write_csv(sources / "results.csv", ["sex", "fis_competitor_id", "fis_code", "name", "nation"],
                      [{"sex": "M", "fis_competitor_id": 239629, "fis_code": 6533316, "name": "BIGATEL Justin", "nation": "USA"}])
            write_csv(sources / "aliases.csv", ["sex", "fis_competitor_id", "fis_code", "fis_name", "canonical_id", "canonical_name"], [])
            kwargs = dict(results=sources/"results.csv", men_chrono=sources/"men.csv", ladies_chrono=sources/"ladies.csv", aliases_path=sources/"aliases.csv")
            before = (sources/"men.csv").read_bytes()
            report = map_identities(**kwargs, output_dir=root/"output", men_reference=sources/"men-reference.csv", ladies_reference=sources/"ladies-reference.csv")
            self.assertEqual(report["match_methods"], {"unique_historical_name": 1})
            with (root/"output/mapped_results.csv").open() as handle:
                self.assertEqual(next(csv.DictReader(handle))["canonical_athlete_id"], "6335")
            self.assertEqual((sources/"men.csv").read_bytes(), before)
            # An ambiguous wider-history name still requires review.
            write_csv(sources/"men-reference.csv", fields, [
                {"Date": "2026-01-01", "ID": i, "Skier": "Justin Bigatel", "Nation": "USA"} for i in [6335, 9999]])
            with self.assertRaisesRegex(IdentityError, "ambiguous"):
                map_identities(**kwargs, output_dir=root/"ambiguous", men_reference=sources/"men-reference.csv", ladies_reference=sources/"ladies-reference.csv")

    def test_accepted_unique_identity_takes_precedence_over_wider_history_collision(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); sources = root/"sources"; sources.mkdir()
            fields = ["Date", "ID", "Skier", "Nation"]
            write_csv(sources/"men.csv", fields, [{"Date": "2026-05-01", "ID": 1, "Skier": "Known Athlete", "Nation": "USA"}])
            write_csv(sources/"ladies.csv", fields, [])
            write_csv(sources/"men-reference.csv", fields, [{"Date": "2025-01-01", "ID": 2, "Skier": "Known Athlete", "Nation": "USA"}])
            write_csv(sources/"ladies-reference.csv", fields, [])
            write_csv(sources/"results.csv", ["sex", "fis_competitor_id", "fis_code", "name", "nation"],
                      [{"sex": "M", "fis_competitor_id": 123, "fis_code": 456, "name": "ATHLETE Known", "nation": "USA"}])
            write_csv(sources/"aliases.csv", ["sex", "fis_competitor_id", "fis_code", "fis_name", "canonical_id", "canonical_name"], [])
            map_identities(results=sources/"results.csv", men_chrono=sources/"men.csv", ladies_chrono=sources/"ladies.csv",
                           aliases_path=sources/"aliases.csv", men_reference=sources/"men-reference.csv", ladies_reference=sources/"ladies-reference.csv", output_dir=root/"output")
            with (root/"output/mapped_results.csv").open() as handle:
                self.assertEqual(next(csv.DictReader(handle))["canonical_athlete_id"], "1")

    def test_fails_closed_for_unknown_athlete(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sources = root / "sources"
            sources.mkdir()
            fields = ["Date", "ID", "Skier", "Nation"]
            write_csv(sources / "men.csv", fields, [])
            write_csv(sources / "ladies.csv", fields, [])
            write_csv(
                sources / "results.csv",
                ["sex", "fis_competitor_id", "fis_code", "name", "nation"],
                [{"sex": "L", "fis_competitor_id": 1, "fis_code": 2, "name": "UNKNOWN Athlete", "nation": "NOR"}],
            )
            write_csv(
                sources / "aliases.csv",
                ["sex", "fis_competitor_id", "fis_code", "fis_name", "canonical_id", "canonical_name"],
                [],
            )
            with self.assertRaisesRegex(IdentityError, "missing identity"):
                map_identities(
                    results=sources / "results.csv",
                    men_chrono=sources / "men.csv",
                    ladies_chrono=sources / "ladies.csv",
                    aliases_path=sources / "aliases.csv",
                    output_dir=root / "output",
                )


import csv,json,tempfile,unittest,hashlib
from pathlib import Path
import cross_country_athlete_registry as r
from alpine_results_identity import map_identities,IdentityError

class AlpineRegistryCandidateTests(unittest.TestCase):
    def seed(self,**changes):
        row={k:'' for k in r.SEED_FIELDS_WITH_LOCAL_ID};row.update(Name='Source Athlete',Country='Norway',Sex='M',LocalID='10',FIScompetitorID='123',FIScode='3001');row.update(changes);return row
    def write(self,p,fields,rows):
        with p.open('w',newline='') as f:w=csv.DictWriter(f,fields);w.writeheader();w.writerows(rows)
    def inputs(self,root,**changes):
        s=root/'sources';s.mkdir();self.write(s/'men.csv',['ID','Skier','Nation','Date'],[dict(ID='10',Skier='Source Athlete',Nation='Norway',Date='2026-01-01')]);self.write(s/'ladies.csv',['ID','Skier','Nation','Date'],[]);self.write(s/'aliases.csv',['sex','fis_competitor_id','fis_code','fis_name','canonical_id','canonical_name'],[]);self.write(s/'results.csv',['sex','fis_competitor_id','fis_code','name','nation'],[dict(sex='M',fis_competitor_id='123',fis_code='3001',name='CHANGED Source Spelling',nation='NOR')]);self.write(s/'athlete_registry.csv',r.SEED_FIELDS_WITH_LOCAL_ID,[self.seed(**changes)]);return dict(results=s/'results.csv',men_chrono=s/'men.csv',ladies_chrono=s/'ladies.csv',aliases_path=s/'aliases.csv',output_dir=root/'mapped')
    def test_missing_country_is_explicit_al_local_unknown_metadata_only(self):
        seed=self.seed(Country='',FIScompetitorID='',FIScode='')
        row=r.from_seed_row(seed,sector='AL');self.assertEqual(r.seed_view([row],sector='AL'),[seed]);self.assertEqual(r.canonical_view([row],sector='AL'),[])
        for sector in ('CC','JP','NK'):
            with self.assertRaises(ValueError):r.from_seed_row(seed,sector=sector)
        for updates in ({'A-tier':'1'},{'A-tier':'0'},{'FirstrecordedAdate':'2026-01-01'},{'FirstSkiSportID':'10'},{'Sex':''}):
            with self.assertRaises(ValueError):r.from_seed_row(dict(seed,**updates),sector='AL')
    def test_duplicate_minus_one_codes_hold_both_natives_without_merging(self):
        one=self.seed(LocalID='',FIScode='-1',**{'A-tier':'0'});two=self.seed(LocalID='',FIScompetitorID='456',FIScode='-1',Sex='L',**{'A-tier':'0'})
        with self.assertRaises(r.RegistryConflict):r.validate_rows([r.from_seed_row(one,sector='AL'),r.from_seed_row(two,sector='AL')])
        rows=[r.from_seed_row(dict(x,FIScode='',notes='DUPLICATE_CODE_HOLD rawFIScode=-1'),sector='AL') for x in (one,two)];r.validate_rows(rows);self.assertEqual(r.canonical_view(rows,sector='AL'),[]);self.assertEqual({x['fis_competitor_id'] for x in rows},{'123','456'})
    def test_actual_mapper_sibling_registry_preserves_existing_local_history(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);kwargs=self.inputs(root);before={p:p.read_bytes() for p in (root/'sources').iterdir()};report=map_identities(**kwargs);self.assertEqual(report['match_methods'],{'unified_provider_binding':1})
            with (root/'mapped/mapped_results.csv').open() as f:self.assertEqual(next(csv.DictReader(f))['canonical_athlete_id'],'10')
            self.assertEqual(before,{p:p.read_bytes() for p in before})
    def test_actual_mapper_wrong_code_or_sex_cannot_rebind(self):
        for changes in ({'FIScode':'999'},{'Sex':'L'}):
            with tempfile.TemporaryDirectory() as tmp:
                with self.assertRaisesRegex(IdentityError,'code/sex'):map_identities(**self.inputs(Path(tmp),**changes))
    def test_actual_mapper_missing_history_is_not_homonym_or_new_id(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(IdentityError,'known_registry_identity_missing_supplied_history'):map_identities(**self.inputs(Path(tmp),LocalID='11'))
    def test_actual_mapper_provider_only_has_no_default_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(IdentityError,'missing identity'):map_identities(**self.inputs(Path(tmp),LocalID='',**{'A-tier':'0'}))
    def test_actual_mapper_does_not_overwrite_accepted_alias(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);kwargs=self.inputs(root,LocalID='11');self.write(root/'sources/aliases.csv',['sex','fis_competitor_id','fis_code','fis_name','canonical_id','canonical_name'],[dict(sex='M',fis_competitor_id='123',fis_code='3001',fis_name='CHANGED Source Spelling',canonical_id='10',canonical_name='Source Athlete')])
            with self.assertRaisesRegex(IdentityError,'retained accepted binding'):map_identities(**kwargs)


if __name__ == "__main__":
    unittest.main()
