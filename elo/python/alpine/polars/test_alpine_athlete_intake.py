"""Unseen-actor normal build/apply/restart tests; fictional inputs, no HTTP."""
import csv,io,json,tempfile,unittest
from pathlib import Path
from datetime import date
from unittest.mock import patch
import alpine_athlete_intake as intake
import alpine_results_participation as part
from alpine_results_update import build_results_update
from alpine_results_identity import IdentityError
from alpine_results_elo_replay import load_starting_states
from alpine_two_run_incremental import IncrementalError
import test_alpine_participation_integration as support
from test_alpine_participation_integration import write_csv,source_html
SEED_FIELDS=['Name','Country','Sex','Birthday','A-tier','FirstrecordedAdate','FirstSkiSportID','LocalID','notes','FIScompetitorID','FIScode','FLGRID','Aliases']
def registry_row(cid):
 r=dict.fromkeys(SEED_FIELDS,'');r.update(Name='Actor'+cid,Country='USA',Sex='M',Birthday='2000-01-01',LocalID=cid,FIScompetitorID=str(1000+int(cid)),FIScode=str(1000+int(cid)),Aliases='[]');return r
def metadata_row(cid,day='2026-03-01',birthday='2000-01-01'):
 return dict(Date=day,ID=cid,Skier='Actor'+cid,Nation='USA',Birthday=birthday,Sex='M',Season='2026',Race='42',Elo='99999',Exp='99999',Place='NOT_A_TARGET')
def incoming(row,cid,finish):
 day=date(2026,12,int(row['Date'].split('/')[1])).isoformat();body=source_html(row['Startlist'].split('raceid=')[1],row['Sex'],day,row['Distance'],second=finish)
 if row['Sex']!='M':
  return body.decode().replace('competitorid=2003','competitorid=2004').replace('>2003<','>2004<').replace('Actor3','Actor4').encode() if finish else body
 return body.decode().replace('competitorid=1004','competitorid='+str(1000+int(cid))).replace('>1004<','>'+str(1000+int(cid))+'<').replace('Actor4','Actor'+cid).encode()
class AthleteIntakeTest(unittest.TestCase):
 def fixture(self,root,cid='47',raw_rows=None,with_registry=True,primary_blank=False,primary_bad=False):
  h=support.NormalParticipationIntegrationTest();a=h.fixture(root)
  if primary_blank or primary_bad:
   p=a/'ladies_chrono.csv';rows=list(csv.DictReader(io.StringIO(p.read_text())));fields=list(rows[0]);rows[-1]['Giant Slalom_Elo']='BAD' if primary_bad else '';write_csv(p,fields,rows);h.commit(a)
  rows=h.schedule(a);boot=h.bootstrap(root,a,rows);one=h.build(root,a,'first',rows,boot);h.apply(root,a,'first',one);h.commit(a);rows=h.schedule(a,True)
  raw_rows=raw_rows if raw_rows is not None else [metadata_row(cid)];write_csv(a/'all_men_scrape.csv',list(raw_rows[0]),raw_rows)
  if with_registry:write_csv(a/'athlete_registry.csv',SEED_FIELDS,[registry_row(cid)])
  h.commit(a);return h,a,rows
 def build(self,root,a,rows,cid='47',finish=False,raw=True,out='next',preflight=False):
  sources={r['Startlist']:incoming(r,cid,finish if r['Sex']=='M' else True) for r in rows}
  return build_results_update(schedule=a/'races.csv',men_chrono=a/'men_chrono.csv',ladies_chrono=a/'ladies_chrono.csv',aliases=a/'fis_identity_aliases.csv',as_of=date(2026,12,14),output_root=root/out,fetcher=lambda url:sources[url],men_reference=a/'all_men_scrape.csv' if raw else None,participation_preflight=preflight)
 def test_unseen_ids_initialize_once_and_survive_nonfinish_then_finish(self):
  for cid in ['47','83','909']:
   with self.subTest(cid=cid),tempfile.TemporaryDirectory() as directory:
    root=Path(directory);h,a,rows=self.fixture(root,cid);real=intake.construct_reference_state
    with patch.object(intake,'construct_reference_state',wraps=real) as construct:
     result=self.build(root,a,rows,cid);self.assertEqual(construct.call_count,1);h.apply(root,a,'next',result);h.commit(a);cp=json.loads((a/part.STATE).read_text());state=next(x['state'] for x in cp['states'] if (x['sex'],x['canonical_athlete_id'])==('M',cid));self.assertEqual(state['experience'],1);self.assertEqual(state['prior_provenance']['source_kind'],intake.KIND);self.assertEqual(len(cp['intake_receipts']),1)
     self.assertNotIn(cid,{r['ID'] for r in csv.DictReader(io.StringIO((a/'men_chrono.csv').read_text()))});first=[json.loads(x) for x in (a/part.TRANS).read_text().splitlines() if json.loads(x)['canonical_athlete_id']==cid and json.loads(x)['sex']=='M'];self.assertEqual(first[0]['pre_experience'],0);self.assertEqual(set(first[0]['pre_ratings'].values()),{1300})
     later=rows+[dict(r,Date='12/14/2026',Race='10',Startlist=r['Startlist'].replace('9002','9003').replace('9102','9103')) for r in rows if r['Date']=='12/13/2026'];write_csv(a/'races.csv',list(later[0]),later);h.commit(a)
     result=self.build(root,a,later,cid,finish=True,raw=False,out='later');h.apply(root,a,'later',result);h.commit(a);self.assertEqual(construct.call_count,1)
    trans=[json.loads(x) for x in (a/part.TRANS).read_text().splitlines() if json.loads(x)['canonical_athlete_id']==cid and json.loads(x)['sex']=='M'];self.assertEqual(len(trans),2);self.assertEqual(trans[1]['pre_experience'],1);self.assertEqual(trans[0]['post_ratings'],trans[1]['pre_ratings']);self.assertIn(cid,{r['ID'] for r in csv.DictReader(io.StringIO((a/'men_chrono.csv').read_text()))});self.assertEqual(self.build(root,a,later,cid,finish=True,raw=False,out='noop')['status'],'no_changes');self.assertFalse(any(e['date']=='2026-03-01' for e in json.loads((a/part.STATE).read_text())['events']))
 def test_existing_primary_blank_uses_original_values(self):
  with tempfile.TemporaryDirectory() as directory:
   root=Path(directory);h,a,rows=self.fixture(root,primary_blank=True);_,original,_=load_starting_states(a/'ladies_chrono.csv',2027);result=self.build(root,a,rows);h.apply(root,a,'next',result);h.commit(a)
   actor=next(json.loads(x) for x in (a/part.TRANS).read_text().splitlines() if json.loads(x)['sex']=='L' and json.loads(x)['canonical_athlete_id']=='4');self.assertEqual(actor['pre_ratings'],original['4'].ratings);self.assertEqual(actor['pre_experience'],original['4'].experience);state=next(x['state'] for x in json.loads((a/part.STATE).read_text())['states'] if (x['sex'],x['canonical_athlete_id'])==('L','4'));self.assertEqual(state['prior_provenance']['blank_prior_rules'][0]['source_column'],'Giant Slalom_Elo')
 def test_nonempty_malformed_primary_cell_never_gets_default(self):
  with tempfile.TemporaryDirectory() as directory:
   root=Path(directory);h,a,rows=self.fixture(root,primary_bad=True);before={n:part.snapshot(a/n) for n in part.PRODUCTS}
   with patch.object(part,'advance_cohort',side_effect=AssertionError('must not rate')),self.assertRaisesRegex(IncrementalError,'unclosed explicit actor priors'):self.build(root,a,rows)
   queue=json.loads((root/'next/participation/intake-review-queue.json').read_text());self.assertTrue(any(x['state']=='REVIEW_INVALID_PRIMARY_PRIOR' and x['sex']=='L' and x['canonical_athlete_id']=='4' for x in queue['cases']));self.assertEqual(before,{n:part.snapshot(a/n) for n in part.PRODUCTS})
 def test_selected_metadata_wrong_sex_rejects(self):
  with tempfile.TemporaryDirectory() as directory:
   root=Path(directory);h,a,rows=self.fixture(root,raw_rows=[dict(metadata_row('47'),Sex='L')])
   with patch.object(part,'advance_cohort',side_effect=AssertionError('must not rate')),self.assertRaisesRegex(IncrementalError,'selected historical metadata sex differs'):self.build(root,a,rows)
 def test_legacy_source_transition_rejects_other_producer_or_changed_math(self):
  self.assertFalse(part.compatible_checkpoint_producer('f'*64))
  real=part.snapshot
  with patch.object(part,'snapshot',side_effect=lambda path:'f'*64 if Path(path).name=='alpine_results_elo_replay.py' else real(path)):
   self.assertFalse(part.compatible_checkpoint_producer(part.LEGACY_INTAKE_PREDECESSOR))
 def test_unknown_native_cannot_use_same_named_raw_history(self):
  with tempfile.TemporaryDirectory() as directory:
   root=Path(directory);h,a,rows=self.fixture(root,with_registry=False);before={n:part.snapshot(a/n) for n in part.PRODUCTS}
   for label in ['blocked','blocked-again']:
    with patch.object(part,'advance_cohort',side_effect=AssertionError('must not rate')),self.assertRaises(IdentityError):self.build(root,a,rows,out=label)
    queue=json.loads((root/label/'participation/intake-review-queue.json').read_text());self.assertEqual(queue['cases'][0]['case_id'],'AL:M:FIS:1047');self.assertEqual(queue['cases'][0]['state'],'REVIEW_IDENTITY_UNRESOLVED')
   self.assertEqual(before,{n:part.snapshot(a/n) for n in part.PRODUCTS})
 def test_future_only_missing_and_conflicting_birthdays_hold(self):
  cases=[('future',[metadata_row('47',day='2026-12-14')],'REVIEW_REFERENCE_MISSING'),('blank',[metadata_row('47',birthday='')],'REVIEW_METADATA_CONFLICT'),('conflict',[metadata_row('47'),metadata_row('47',day='2026-03-02',birthday='1999-01-01')],'REVIEW_METADATA_CONFLICT')]
  for label,records,state in cases:
   with self.subTest(label=label),tempfile.TemporaryDirectory() as directory:
    root=Path(directory);h,a,rows=self.fixture(root,raw_rows=records)
    with patch.object(part,'advance_cohort',side_effect=AssertionError('must not rate')),self.assertRaises(IdentityError):self.build(root,a,rows)
    queue=json.loads((root/'next/participation/intake-review-queue.json').read_text());self.assertEqual(queue['cases'][0]['state'],state)
 def test_only_explicit_registry_year_precision_allows_matching_year(self):
  for marker,year,allowed in [(True,'2000',True),(False,'2000',False),(True,'1999',False)]:
   with self.subTest(marker=marker,year=year),tempfile.TemporaryDirectory() as directory:
    root=Path(directory);h,a,rows=self.fixture(root,raw_rows=[metadata_row('47',birthday=year+'-06-21')]);r=registry_row('47')
    if marker:r['notes']='Birthday YEAR-only Jan1 precision placeholder'
    write_csv(a/'athlete_registry.csv',SEED_FIELDS,[r])
    if h.git(a,'status','--porcelain').strip():h.commit(a)
    if allowed:
     result=self.build(root,a,rows);self.assertEqual(result['status'],'candidate');cp=json.loads((root/'next/participation/promotion'/part.STATE).read_text());self.assertEqual(cp['intake_receipts'][0]['receipt']['registry_birthday_comparison_precision'],'year')
    else:
     with self.assertRaises(IdentityError):self.build(root,a,rows)
 def test_provider_code_conflict_holds(self):
  with tempfile.TemporaryDirectory() as directory:
   root=Path(directory);h,a,rows=self.fixture(root);r=registry_row('47');r['FIScode']='9999';write_csv(a/'athlete_registry.csv',SEED_FIELDS,[r]);h.commit(a)
   with patch.object(part,'advance_cohort',side_effect=AssertionError('must not rate')),self.assertRaises(IdentityError):self.build(root,a,rows)
   self.assertEqual(json.loads((root/'next/participation/intake-review-queue.json').read_text())['cases'][0]['state'],'REVIEW_IDENTITY_CONFLICT')
 def test_uncommitted_wrong_role_and_symlink_sources_reject(self):
  for mode in ['uncommitted','wrong_path','symlink']:
   with self.subTest(mode=mode),tempfile.TemporaryDirectory() as directory:
    root=Path(directory);h,a,rows=self.fixture(root);path=a/'all_men_scrape.csv'
    if mode=='uncommitted':path.write_bytes(path.read_bytes()+b'\n')
    elif mode=='wrong_path':path=a/'other.csv';path.write_bytes((a/'all_men_scrape.csv').read_bytes())
    else:
     saved=a/'saved.csv';path.rename(saved);path.symlink_to(saved)
    with self.assertRaises(IncrementalError):intake.project_metadata(path,root=a,revision=h.git(a,'rev-parse','HEAD').decode().strip(),sex='M',cutoffs={'47':'2026-12-13'})
 def test_quoted_newlines_keep_raw_record_locator(self):
  with tempfile.TemporaryDirectory() as directory:
   root=Path(directory);h,a,rows=self.fixture(root,raw_rows=[dict(metadata_row('47'),Skier='Actor47\nFixture')]);path=a/'all_men_scrape.csv';raw=path.read_bytes();projected,source=intake.project_metadata(path,root=a,revision=h.git(a,'rev-parse','HEAD').decode().strip(),sex='M',cutoffs={'47':'2026-12-13'});seed=projected['47'][0];self.assertEqual(intake.digest(raw[seed['source_byte_offset']:]),seed['source_raw_row_sha256']);self.assertEqual(source['sha256'],intake.digest(raw));self.assertEqual(seed['Skier'],'Actor47\nFixture')
 def test_preflight_constructs_no_state(self):
  with tempfile.TemporaryDirectory() as directory:
   root=Path(directory);h,a,rows=self.fixture(root)
   with patch.object(part,'advance_cohort',side_effect=AssertionError('must not rate')),patch.object(part,'_initial_state',side_effect=AssertionError('must not initialize')),patch.object(intake,'construct_reference_state',side_effect=AssertionError('must not initialize')):
    self.assertEqual(self.build(root,a,rows,preflight=True)['status'],'preflight')
   self.assertFalse((root/'next/participation/promotion').exists())
 def test_different_provider_id_cannot_reuse_retained_metadata_by_name(self):
  with tempfile.TemporaryDirectory() as directory:
   root=Path(directory);h,a,rows=self.fixture(root);result=self.build(root,a,rows);h.apply(root,a,'next',result);h.commit(a)
   later=rows+[dict(r,Date='12/14/2026',Race='10',Startlist=r['Startlist'].replace('9002','9003').replace('9102','9103')) for r in rows if r['Date']=='12/13/2026'];write_csv(a/'races.csv',list(later[0]),later);h.commit(a)
   sources={r['Startlist']:incoming(r,'47',True).replace(b'1047',b'9947') for r in later}
   with patch.object(part,'advance_cohort',side_effect=AssertionError('must not rate')),self.assertRaisesRegex(IdentityError,'cannot transfer'):
    build_results_update(schedule=a/'races.csv',men_chrono=a/'men_chrono.csv',ladies_chrono=a/'ladies_chrono.csv',aliases=a/'fis_identity_aliases.csv',as_of=date(2026,12,14),output_root=root/'other-provider',fetcher=lambda url:sources[url])
   queue=json.loads((root/'other-provider/participation/intake-review-queue.json').read_text());self.assertTrue(any(x['state']=='REVIEW_IDENTITY_CONFLICT' and x['native']=='9947' for x in queue['cases']))
 def test_retained_receipt_tamper_or_removal_fails_before_next_batch(self):
  for mode in ['body','remove','state_binding']:
   with self.subTest(mode=mode),tempfile.TemporaryDirectory() as directory:
    root=Path(directory);h,a,rows=self.fixture(root);result=self.build(root,a,rows);h.apply(root,a,'next',result);h.commit(a);cp=json.loads((a/part.STATE).read_text())
    if mode=='body':cp['intake_receipts'][0]['receipt']['seed']['Birthday']='1999-01-01'
    elif mode=='remove':cp['intake_receipts']=[]
    else:
     target=next(x for x in cp['states'] if x['canonical_athlete_id']=='47' and x['sex']=='M');target['state']['prior_provenance']['reference_manifest_sha256']='a'*64;cp['state_sha256']=part.digest(part.encoded(cp['states']))
    (a/part.STATE).write_bytes(part.encoded(cp));h.commit(a)
    with self.assertRaises(IncrementalError):self.build(root,a,rows,out='rejected')
 def test_exact_legacy_checkpoint_transition_preserves_ratings(self):
  with tempfile.TemporaryDirectory() as directory:
   root=Path(directory);h,a,rows=self.fixture(root);cp=json.loads((a/part.STATE).read_text());cp['producer_sha256']=part.LEGACY_INTAKE_PREDECESSOR;(a/part.STATE).write_bytes(part.encoded(cp));h.commit(a);result=self.build(root,a,rows);h.apply(root,a,'next',result);h.commit(a);new=json.loads((a/part.STATE).read_text());self.assertEqual(new['producer_parent_sha256'],part.LEGACY_INTAKE_PREDECESSOR);self.assertEqual(new['producer_sha256'],part.producer())
if __name__=='__main__':unittest.main()
