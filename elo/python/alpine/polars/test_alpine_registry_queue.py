"""Supplied metadata and tiny genuine Git only; no original bodies/provider."""

from pathlib import Path
import io, os, shutil, subprocess, sys, tempfile, unittest
from unittest.mock import patch
import alpine_registry_queue as q


def event(native="1", sex="M", day="2026-12-13", race=9):
    return dict(
        event_id="FIS:AL:" + native,
        source_event_id=native,
        sex=sex,
        season=2027,
        date=day,
        race=race,
        discipline="Slalom",
        source_url="https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid="
        + native,
        source_sha256="a" * 64,
    )


def row(e, native="1001", elo=True):
    return dict(
        e,
        fis_competitor_id=native,
        fis_code=native,
        name="Source Athlete",
        nation="USA",
        result_status="FINISHED" if elo else "DNS1",
        elo_eligible=elo,
        official_place=1 if elo else None,
        elo_order=1 if elo else None,
    )


def project(events, rows, store=None, ledger=None, bindings=None, ready=()):
    return q.project(
        events=events,
        observations=rows,
        store=store or q.queue.empty_store(),
        ledger=ledger or dict(schema_version=q.LEDGER, contexts=[], pending=[]),
        accepted_bindings=bindings or {},
        ready_actors=ready,
        cutoff="2026-12-20",
    )


class ProjectionTests(unittest.TestCase):
    def test_exact_checkpoint_predecessor_requires_unchanged_original_law(self):
        import alpine_results_participation as part

        self.assertTrue(
            part.compatible_checkpoint_producer(part.REGISTRY_INTAKE_PREDECESSOR)
        )
        self.assertFalse(part.compatible_checkpoint_producer("f" * 64))
        with patch.object(part, "snapshot", return_value="0" * 64):
            self.assertFalse(
                part.compatible_checkpoint_producer(part.REGISTRY_INTAKE_PREDECESSOR)
            )

    def test_normal_cli_forwards_opt_in_and_default_stays_legacy(self):
        import alpine_results_update as update

        base = [
            "update",
            "--schedule",
            "schedule.csv",
            "--men-chrono",
            "men_chrono.csv",
            "--ladies-chrono",
            "ladies_chrono.csv",
            "--aliases",
            "aliases.csv",
            "--as-of",
            "2026-12-13",
            "--output-root",
            "out",
        ]
        for extra, expected in [
            ([], None),
            (["--registry-queue", "queue.json"], Path("queue.json")),
        ]:
            with (
                patch.object(sys, "argv", base + extra),
                patch.object(update, "find_missing_races", return_value=([], 0)),
                patch.object(
                    update,
                    "build_results_update",
                    return_value={"status": "no_changes"},
                ) as build,
                patch("sys.stdout", new=io.StringIO()),
            ):
                self.assertEqual(update.main(), 0)
                self.assertEqual(build.call_args.kwargs["registry_queue"], expected)

    def test_full_raw_independent_product_and_coupled_later_event(self):
        events = [event(), event("2", day="2026-12-14", race=10), event("3", "L")]
        rows = [
            row(events[0]),
            row(events[0], "1002"),
            row(events[1]),
            row(events[2], "2001"),
        ]
        bindings = {
            ("M", "1001"): dict(
                local_id="1", provider_code="1001", source_role="canonical_local"
            ),
            ("L", "2001"): dict(
                local_id="1", provider_code="2001", source_role="canonical_local"
            ),
        }
        report, store, ledger, _, allowed = project(
            events, rows, bindings=bindings, ready=[("M", "1"), ("L", "1")]
        )
        self.assertEqual(allowed, {"FIS:AL:3"})
        self.assertEqual(len(report["entrants"]), 4)
        self.assertEqual(sum(len(c["rows"]) for c in ledger["contexts"]), 4)
        self.assertEqual(
            report["events"][1]["withheld_reason"], "coupled_rating_season_pending"
        )
        self.assertEqual(report["canonical_rating"]["eligible_input_rows"], 1)
        self.assertEqual(
            report["canonical_rating"]["blocked_season_sex_components"], [[2027, "M"]]
        )
        q.validate_correspondence(report, store, ledger, rows)

    def test_zero_pending_and_approval_idempotent_resumption(self):
        e = event()
        rows = [row(e)]
        report, store, ledger, _, allowed = project([e], rows)
        self.assertFalse(allowed)
        self.assertEqual(report["canonical_rating"]["eligible_input_rows"], 0)
        key = q.queue.identity_key(
            sector="AL", provider="FIS", sex="M", native_id="1001"
        )
        binding = dict(
            sector="AL",
            sex="M",
            local_id="7",
            source_role="canonical_local",
            provider_code="1001",
            authority_sha256="1" * 64,
        )
        store = q.queue.decide(
            store,
            iid=q.queue.item_id(key),
            action="approve",
            binding=binding,
            known_targets=[("AL", "M", "7", "canonical_local")],
            reason="fictional exact source",
            evidence=["fixture://proof"],
            reviewer="fixture",
        )
        resumed = project([e], rows, store=store, ledger=ledger, ready=[("M", "7")])
        self.assertEqual(resumed[-1], {e["event_id"]})
        repeat = project(
            [e], rows, store=resumed[1], ledger=resumed[2], ready=[("M", "7")]
        )
        self.assertEqual(resumed[1:3], repeat[1:3])
        self.assertEqual(repeat[0]["entrants"][0]["canonical_local_id"], "7")

    def test_known_identity_is_not_new_state_or_history(self):
        e = event()
        b = {
            ("M", "1001"): dict(
                local_id="7", provider_code="1001", source_role="canonical_local"
            )
        }
        report, _, _, _, allowed = project([e], [row(e)], bindings=b)
        entry = report["entrants"][0]
        self.assertEqual(entry["identity_state"], "known")
        self.assertEqual(entry["reason"], "canonical_state_authority_pending")
        self.assertEqual(entry["history_state"], "unchecked")
        self.assertFalse(allowed)

    def test_same_numeric_crosssport_and_crosssex_are_separate(self):
        m = event()
        l = event("2", "L")
        r, store, _, _, _ = project([m, l], [row(m), row(l)])
        self.assertNotEqual(
            r["entrants"][0]["queue_item_id"], r["entrants"][1]["queue_item_id"]
        )
        self.assertNotEqual(
            q.queue.item_id(
                q.queue.identity_key(
                    sector="JP", provider="FIS", sex="M", native_id="1001"
                )
            ),
            r["entrants"][0]["queue_item_id"],
        )

    def test_source_revision_conflict_is_not_silently_replaced(self):
        e = event()
        first = project([e], [row(e)])
        changed = row(e)
        changed["official_place"] = 2
        report, _, ledger, _, _ = project(
            [e], [changed], store=first[1], ledger=first[2]
        )
        self.assertEqual(len(ledger["contexts"]), 2)
        self.assertEqual(
            report["events"][0]["withheld_reason"], "source_context_conflict"
        )

    def test_dns1_unknown_preserved_without_fabricated_start(self):
        e = event()
        report, store, _, _, allowed = project([e], [row(e, elo=False)])
        self.assertEqual(allowed, set())
        self.assertEqual(
            report["events"][0]["withheld_reason"], "unsupported_zero_rating_cohort"
        )
        self.assertEqual(report["canonical_rating"]["eligible_input_rows"], 0)
        self.assertFalse(report["entrants"][0]["elo_eligible"])
        self.assertEqual(len(store["items"]), 1)

    def test_wrong_code_and_duplicate_are_pending_not_dropped(self):
        e = event()
        b = {
            ("M", "1001"): dict(
                local_id="1", provider_code="DIFFERENT", source_role="canonical_local"
            )
        }
        r, _, ledger, _, allowed = project(
            [e], [row(e), row(e)], bindings=b, ready=[("M", "1")]
        )
        self.assertFalse(allowed)
        self.assertEqual(r["identity_counts"], {"conflict": 2})
        self.assertEqual(len(ledger["contexts"][0]["rows"]), 2)

    def test_local_collision_is_raw_conflict_without_canonical_routing(self):
        e = event()
        bindings = {
            ("M", n): dict(local_id="1", provider_code=n, source_role="canonical_local")
            for n in ["1001", "1002"]
        }
        report, store, ledger, _, allowed = project(
            [e], [row(e), row(e, "1002")], bindings=bindings, ready=[("M", "1")]
        )
        self.assertFalse(allowed)
        self.assertTrue(
            all(
                r["identity_state"] == "conflict" and r["canonical_local_id"] is None
                for r in report["entrants"]
            )
        )
        self.assertTrue(all(i["candidates"] for i in store["items"]))
        self.assertEqual(len(ledger["contexts"][0]["rows"]), 2)

    def test_accepted_head_change_does_not_duplicate_same_source_occurrence(self):
        e = event()
        rows = [row(e)]
        b = {
            ("M", "1001"): dict(
                local_id="1",
                provider_code="1001",
                source_role="canonical_local",
                authority_sha256="a" * 64,
                binding_source="accepted_registry",
            )
        }
        first = q.project(
            events=[e],
            observations=rows,
            store=q.queue.empty_store(),
            ledger=dict(schema_version=q.LEDGER, contexts=[], pending=[]),
            accepted_bindings=b,
            ready_actors=[("M", "1")],
            cutoff="2026-12-20",
            accepted_revision="1" * 40,
        )
        second = q.project(
            events=[e],
            observations=rows,
            store=first[1],
            ledger=first[2],
            accepted_bindings=b,
            ready_actors=[("M", "1")],
            cutoff="2026-12-20",
            accepted_revision="2" * 40,
        )
        self.assertEqual(first[1:3], second[1:3])
        self.assertEqual(len(second[1]["items"][0]["occurrences"]), 1)

    def test_corruption_and_dropped_appearance_reject(self):
        e = event()
        rows = [row(e)]
        report, store, ledger, _, _ = project([e], rows)
        report["entrants"][0]["provider_code"] = "wrong"
        with self.assertRaises(ValueError):
            q.validate_correspondence(report, store, ledger, rows)
        with self.assertRaises(ValueError):
            project([e], [])


class NormalBuilderTests(unittest.TestCase):
    def test_actual_unittest_discovery_keeps_alpine_test_module_precedence(self):
        """The old shared-path prepend imports another sport's same-named test."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            al = root / "elo/python/alpine/polars"
            shared = root / "elo/python/ski/polars"
            al.mkdir(parents=True)
            shared.mkdir(parents=True)
            helper = Path(q.__file__).read_text()
            for name in [
                "athlete_identity_queue.py",
                "athlete_registry_tools.py",
                "cross_country_athlete_registry.py",
                "cross_country_prediction_sources.py",
            ]:
                shutil.copyfile(q.SHARED / name, shared / name)
            test = "import unittest\nclass Marker(unittest.TestCase):\n def test_marker(self): self.assertTrue(True)\n"
            (al / "test_a_intake.py").write_text("import alpine_registry_queue\n")
            for folder in [al, shared]:
                (folder / "test_promote_schedule.py").write_text(test)
            for previous in [True, False]:
                code = (
                    helper.replace(
                        "sys.path.append(str(SHARED))",
                        "sys.path.insert(0, str(SHARED))",
                    )
                    if previous
                    else helper
                )
                (al / "alpine_registry_queue.py").write_text(code)
                result = subprocess.run(
                    [
                        sys.executable,
                        "-B",
                        "-m",
                        "unittest",
                        "discover",
                        "-s",
                        str(al),
                        "-p",
                        "test_*.py",
                    ],
                    cwd=root,
                    env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"),
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                if previous:
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("incorrectly imported", result.stderr)
                    self.assertIn(str(shared), result.stderr)
                else:
                    self.assertEqual(
                        result.returncode, 0, result.stdout + result.stderr
                    )
                    self.assertIn("Ran 1 test", result.stderr)

    def test_native_child_uses_fixture_modules_from_ci_like_parent_cwd(self):
        """Python -c prefers cwd over PYTHONPATH; the child must choose its repo."""
        with tempfile.TemporaryDirectory() as temporary:
            repo = Path(temporary).resolve()
            al = repo / "elo/python/alpine/polars"
            shared = repo / "elo/python/ski/polars"
            al.mkdir(parents=True)
            shared.mkdir(parents=True)
            shutil.copyfile(q.__file__, al / "alpine_registry_queue.py")
            shutil.copyfile(
                q.SHARED / "athlete_identity_queue.py",
                shared / "athlete_identity_queue.py",
            )
            command = [
                sys.executable,
                "-B",
                "-c",
                "import alpine_registry_queue as q; print(q.__file__)",
            ]
            env = dict(os.environ, PYTHONPATH=str(al), PYTHONDONTWRITEBYTECODE="1")
            previous = subprocess.check_output(
                command, cwd=Path(q.__file__).parent, env=env, text=True, timeout=10
            )
            fixed = subprocess.check_output(
                command, cwd=repo, env=env, text=True, timeout=10
            )
            self.assertEqual(
                Path(previous.strip()).resolve(), Path(q.__file__).resolve()
            )
            self.assertNotEqual(
                Path(previous.strip()).resolve(), al / "alpine_registry_queue.py"
            )
            self.assertEqual(
                Path(fixed.strip()).resolve(), al / "alpine_registry_queue.py"
            )

    def test_two_normal_builder_apply_calls_pending_then_approval(self):
        """Actual normal functions in a code-only accepted Git checkout, no science IO."""
        script = r"""
from pathlib import Path
import csv,json,os,sys
from datetime import date
import alpine_registry_queue as q
import alpine_results_participation as part
from alpine_results_update import build_results_update
from test_alpine_participation_integration import NormalParticipationIntegrationTest,source_html,write_csv
root=Path(sys.argv[1]);repo=Path(sys.argv[2]);assert Path(q.__file__).resolve()==repo/'elo/python/alpine/polars/alpine_registry_queue.py';assert Path(part.__file__).resolve()==repo/'elo/python/alpine/polars/alpine_results_participation.py';accepted=repo/'elo/python/alpine/polars/excel365';accepted.mkdir()
f=NormalParticipationIntegrationTest();seed=f.fixture(root/'seed');
for p in seed.glob('*.csv'):(accepted/p.name).write_bytes(p.read_bytes())
def git(*a):return q.git(repo,*a)
def commit():git('add','.');git('commit','-qm','supplied accepted fixture')
git('init','-q');git('config','user.name','Fixture');git('config','user.email','fixture@example.test');commit()
rows=f.schedule(accepted);boot=f.bootstrap(root,accepted,rows)
# Real unchanged initializer/builder adopts only supplied fixture states.
sources={r['Startlist']:source_html(r['Startlist'].split('raceid=')[1],r['Sex'],'2026-12-12',r['Distance']) for r in rows}
base=dict(schedule=accepted/'races.csv',men_chrono=accepted/'men_chrono.csv',ladies_chrono=accepted/'ladies_chrono.csv',aliases=accepted/'fis_identity_aliases.csv',as_of=date(2026,12,13),fetcher=lambda u:sources[u])
one=build_results_update(**base,output_root=root/'initial',participation_bootstrap=boot[0],participation_bootstrap_sha256=boot[1]);part.apply_candidate(promotion=root/'initial/participation/promotion',accepted=accepted,expected_report_sha256=one['participation_promotion_sha256']);commit()
# Admit exact existing sources for all rating actors except M1004.
fields=['sex','fis_competitor_id','fis_code','fis_name','canonical_id','canonical_name'];aliases=[]
for sex,prefix in [('M',1000),('L',2000)]:
 for i in range(1,5):
  if sex=='M' and i==4:continue
  aliases.append(dict(sex=sex,fis_competitor_id=str(prefix+i),fis_code=str(prefix+i),fis_name='Actor'+str(i),canonical_id=str(i),canonical_name='Actor'+str(i)))
from cross_country_athlete_registry import SEED_FIELDS_WITH_LOCAL_ID
catalogue=dict.fromkeys(SEED_FIELDS_WITH_LOCAL_ID,'');catalogue.update(Name='Actor4',Country='USA',Sex='M',LocalID='4',Aliases='[]');catalogue['A-tier']='0'
write_csv(accepted/'athlete_registry.csv',SEED_FIELDS_WITH_LOCAL_ID,[catalogue])
rows=f.schedule(accepted,True);commit()
base['fetcher']=lambda u:source_html(u.split('raceid=')[1],next(r['Sex'] for r in rows if r['Startlist']==u),'2026-12-13',next(r['Distance'] for r in rows if r['Startlist']==u),True)
queue_path=repo/q.QUEUE_TARGET;before={n:(accepted/n).read_bytes() for n in part.PRODUCTS}
baseline=build_results_update(**base,output_root=root/'unconditional-baseline');expected_ladies=(root/'unconditional-baseline/participation/promotion/ladies_chrono.csv').read_bytes()
# A committed shared review during projection must survive; never repin stale bytes.
from unittest.mock import patch
original_project=q.project
race={}
def concurrent_review(**kwargs):
 result=original_project(**kwargs)
 key=q.queue.identity_key(sector='AL',provider='FIS',sex='M',native_id='1004')
 binding=dict(sector='AL',sex='M',local_id='4',source_role='canonical_local',provider_code='1004',authority_sha256='1'*64)
 approved=q.queue.decide(result[1],iid=q.queue.item_id(key),action='approve',binding=binding,known_targets=[('AL','M','4','canonical_local')],reason='fictional concurrent approval',evidence=['fixture://proof'],reviewer='fixture')
 q.queue.atomic_update(queue_path,lambda old:approved)
 commit();race['sha']=q.digest(queue_path)
 return result
try:
 with patch.object(q,'project',concurrent_review):build_results_update(**base,registry_queue=queue_path,output_root=root/'race')
 raise AssertionError('concurrent committed review was repinned')
except ValueError as exc:assert 'changed during raw projection' in str(exc)
assert q.digest(queue_path)==race['sha'] and len(q.queue.load_store(queue_path)['decisions'])==1
assert not (root/'race/participation/registry-intake/report.json').exists()
assert before=={n:(accepted/n).read_bytes() for n in part.PRODUCTS}
# Alternate committed input roles cannot replace the reviewed canonical queue.
alternate=queue_path.with_name('alternate.json');alternate.write_bytes(q.enc(q.queue.empty_store()));commit()
try:
 build_results_update(**base,registry_queue=alternate,output_root=root/'alternate')
 raise AssertionError('alternate queue role admitted')
except ValueError as exc:assert 'noncanonical Alpine queue/raw ledger role' in str(exc)
assert q.digest(queue_path)==race['sha'] and len(q.queue.load_store(queue_path)['decisions'])==1
try:
 q.stage(out=root/'alternate-ledger',events=[],observations=[],queue_path=queue_path,ledger_path=alternate,aliases=accepted/'fis_identity_aliases.csv',registry=None,ready_actors=(),cutoff='2026-12-13',accepted_root=accepted)
 raise AssertionError('alternate raw ledger role admitted')
except ValueError as exc:assert 'noncanonical Alpine queue/raw ledger role' in str(exc)
assert q.digest(queue_path)==race['sha']
# Restore only this fictional test queue to exercise the original zero case.
queue_path.unlink();alternate.unlink();commit()
zero=build_results_update(**base,registry_queue=queue_path,output_root=root/'zero');assert zero['status']=='identity_pending';zs=root/'zero/participation/registry-intake/report.json'
# Even a caller-supplied report hash must not waive exact destination preimages.
saved=zs.read_bytes();invalid=json.loads(saved);invalid['input_pins']=[p for p in invalid['input_pins'] if p['path']!=q.QUEUE_TARGET];zs.write_bytes(q.enc(invalid))
try:
 q.apply_raw(zs,q.snapshot_report(zs))
 raise AssertionError('missing canonical role preimage admitted')
except ValueError as exc:assert 'canonical raw role preimage' in str(exc)
finally:zs.write_bytes(saved)
assert not queue_path.exists() and not (repo/q.RAW_TARGET).exists()

from unittest.mock import patch
original_replace=q.os.replace
def fail_second(src,dst):
 if Path(dst)==repo/q.RAW_TARGET:raise OSError('supplied second-product failure')
 return original_replace(src,dst)
try:
 with patch.object(q.os,'replace',fail_second):q.apply_raw(zs,zero['registry_intake_sha256'])
 raise AssertionError('rollback injection did not fail')
except OSError:pass
assert not queue_path.exists() and not (repo/q.RAW_TARGET).exists();assert before=={n:(accepted/n).read_bytes() for n in part.PRODUCTS}
zero_raw=q.apply_raw(zs,zero['registry_intake_sha256']);(root/'zero-raw-application.json').write_bytes(q.enc(zero_raw));commit()
zf=q.finalize(report_path=zs,expected_sha=zero['registry_intake_sha256'],published=git('rev-parse','HEAD'),remote=git('rev-parse','HEAD'),accepted=accepted,output=root/'zero-final.json',raw_application=root/'zero-raw-application.json');assert zf['canonical_rating']['rated_accepted_rows']==0
assert before=={n:(accepted/n).read_bytes() for n in part.PRODUCTS}
write_csv(accepted/'fis_identity_aliases.csv',fields,aliases);commit()
two=build_results_update(**base,registry_queue=queue_path,output_root=root/'pending');source=root/'pending/participation/registry-intake/report.json';raw=q.apply_raw(source,two['registry_intake_sha256']);(root/'raw-application.json').write_bytes(q.enc(raw));promotion=root/'pending/participation/promotion';application=part.apply_candidate(promotion=promotion,accepted=accepted,expected_report_sha256=two['participation_promotion_sha256']);(root/'application.json').write_bytes(q.enc(application));commit()
assert (accepted/'men_chrono.csv').read_bytes()==before['men_chrono.csv'];assert (accepted/'ladies_chrono.csv').read_bytes().startswith(before['ladies_chrono.csv']);assert (accepted/'ladies_chrono.csv').read_bytes()==expected_ladies
final=q.finalize(report_path=source,expected_sha=two['registry_intake_sha256'],published=git('rev-parse','HEAD'),remote=git('rev-parse','HEAD'),accepted=accepted,output=root/'final.json',promotion=promotion,application=root/'application.json',raw_application=root/'raw-application.json');assert final['canonical_rating']['rated_accepted_rows']==3
# Actual source correspondence cannot be replaced by an inflated eligible/rated tally.
prpath=promotion/'report.json';appath=root/'application.json';saved_pr=prpath.read_bytes();saved_ar=appath.read_bytes()
corrupt=json.loads(saved_pr);corrupt['classified_rows']+=1;prpath.write_bytes(q.enc(corrupt));badapp=json.loads(saved_ar);badapp['report_sha256']=q.snapshot_report(prpath);appath.write_bytes(q.enc(badapp))
try:
 q.finalize(report_path=source,expected_sha=two['registry_intake_sha256'],published=git('rev-parse','HEAD'),remote=git('rev-parse','HEAD'),accepted=accepted,output=root/'corrupt-final.json',promotion=promotion,application=appath,raw_application=root/'raw-application.json')
 raise AssertionError('inflated rated rows accepted')
except ValueError as exc:assert "actual normal output counts" in str(exc)
finally:prpath.write_bytes(saved_pr);appath.write_bytes(saved_ar)
assert not (root/'corrupt-final.json').exists()
store=q.queue.load_store(queue_path);key=q.queue.identity_key(sector='AL',provider='FIS',sex='M',native_id='1004');binding=dict(sector='AL',sex='M',local_id='4',source_role='canonical_local',provider_code='1004',authority_sha256='1'*64)
import subprocess
subprocess.run([sys.executable,'-B',str(q.SHARED/'athlete_identity_queue.py'),'decide','--queue',str(queue_path),'--item-id',q.queue.item_id(key),'--action','approve','--registry',str(accepted/'athlete_registry.csv'),'--local-id','4','--reason','fictional exact native/code existing local','--reviewer','fixture','--evidence','fixture://source','--expected-sha256',q.digest(queue_path)],check=True)
commit()
ladies=(accepted/'ladies_chrono.csv').read_bytes();three=build_results_update(**base,registry_queue=queue_path,output_root=root/'resumed');source3=root/'resumed/participation/registry-intake/report.json';q.apply_raw(source3,three['registry_intake_sha256']);part.apply_candidate(promotion=root/'resumed/participation/promotion',accepted=accepted,expected_report_sha256=three['participation_promotion_sha256']);commit();assert (accepted/'ladies_chrono.csv').read_bytes()==ladies;assert (accepted/'men_chrono.csv').read_bytes().startswith(before['men_chrono.csv'])
assert sum(len(i['occurrences']) for i in q.queue.load_store(queue_path)['items'])==8;assert len(q.read(repo/q.RAW_TARGET)['contexts'])==2
closed={n:(accepted/n).read_bytes() for n in part.PRODUCTS}
again=build_results_update(**base,registry_queue=queue_path,output_root=root/'noop');assert again['status']=='no_changes';assert closed=={n:(accepted/n).read_bytes() for n in part.PRODUCTS}
print(json.dumps(dict(status='passed',pending_then_approved=True,independent_ladies_rows=3,raw_appearances=q.read(source)['source_appearance_count'],original_men_prefix=True,no_duplicate_on_repeat=True)))
"""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            (root / "seed").mkdir()
            repo = root / "repo"
            al = repo / "elo/python/alpine/polars"
            shared = repo / "elo/python/ski/polars"
            al.mkdir(parents=True)
            shared.mkdir(parents=True)
            # Source files only; never copy data folders from a real checkout.
            for p in Path(__file__).parent.glob("*.py"):
                shutil.copyfile(p, al / p.name)
            for name in [
                "athlete_identity_queue.py",
                "athlete_registry_tools.py",
                "cross_country_athlete_registry.py",
                "cross_country_prediction_sources.py",
            ]:
                shutil.copyfile(q.SHARED / name, shared / name)
            env = dict(
                os.environ,
                PYTHONDONTWRITEBYTECODE="1",
                PYTHONPATH=str(al),
                GIT_NO_LAZY_FETCH="1",
                GIT_NO_REPLACE_OBJECTS="1",
                GIT_ALLOW_PROTOCOL="",
                GIT_TERMINAL_PROMPT="0",
            )
            p = subprocess.run(
                [sys.executable, "-B", "-c", script, str(root), str(repo)],
                env=env,
                cwd=repo,
                capture_output=True,
                text=True,
                timeout=90,
            )
            self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
            self.assertIn('"status": "passed"', p.stdout)


if __name__ == "__main__":
    unittest.main()
