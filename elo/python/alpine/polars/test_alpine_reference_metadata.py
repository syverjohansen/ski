import copy,csv,json,tempfile,unittest
from pathlib import Path
from datetime import date
from unittest.mock import patch
from bs4 import BeautifulSoup
import test_alpine_participation_integration as support
from test_alpine_participation_integration import write_csv,source_html
from alpine_results_update import build_results_update
from alpine_two_run_incremental import IncrementalError
import alpine_results_participation as part
import alpine_reference_metadata as ref

def bundle(root,ids=('5',)):
 rows=[];descriptors=[];ordinal=2
 for lid in ids:
  row=dict.fromkeys(ref.FIELDS,'');row.update(Date='2026-03-01',ID=lid,Skier='Actor'+lid,Nation='USA',Birthday='2000-01-01',Sex='M',Season='2026',Race='42',Distance='Giant Slalom',City='Prior',Place='1',source_record_ordinal=str(ordinal),source_byte_offset=str(ordinal*200),source_raw_row_sha256=part.digest(('fictionalraw'+lid).encode()));rows.append(row);ordinal+=1
  descriptors.append(dict(sex='M',canonical_athlete_id=lid,fis_competitor_id=str(1000+int(lid)),fis_code=str(1000+int(lid)),first_event_date='2026-12-12',first_event_id='FIS:AL:9001',canonical_name='Actor'+lid,canonical_nation='USA',birthday_sha256=part.digest(row['Birthday'].encode()),seed_record_ordinal=int(row['source_record_ordinal']),seed_raw_row_sha256=row['source_raw_row_sha256'],reference_rows=1))
 csvpath=root/'selected-reference.csv';write_csv(csvpath,list(ref.FIELDS),rows);manifest=root/'reference-manifest.json';manifest.write_bytes(part.encoded(dict(schema=ref.SCHEMA,policy=ref.POLICY,metadata_file=csvpath.name,metadata_bytes=csvpath.stat().st_size,metadata_sha256=part.snapshot(csvpath),source=dict(blob='a'*40,sha256='b'*64,bytes=12345,EOF=True,eof_receipt_sha256='c'*64),actors=[dict(sex='M',canonical_athlete_id=lid,rows=1) for lid in ids])));return manifest,descriptors

def adapted_source(r):
 day=date(2026,12,int(r['Date'].split('/')[1])).isoformat();second=day!='2026-12-12';body=source_html(r['Startlist'].split('raceid=')[1],r['Sex'],day,r['Distance'],second)
 if r['Sex']!='M':return body
 soup=BeautifulSoup(body,'html.parser');dns=next(x for x in soup.select('.table') if 'Did not start 1st run' in x.select_one('.table__head').get_text());new=dns.select_one('.table-row').extract();dns.decompose()
 if not second:
  dnf=next(x for x in soup.select('.table') if 'Did not finish 1st run' in x.select_one('.table__head').get_text());dnf.select_one('.table__body').append(new)
 else:
  old=soup.select('#events-info-results .table-row')[-1];old['href']=old['href'].replace('1004','1005');old.select_one('.athlete-name').string='Actor5';old.select_one('.justify-right.gray.pr-1').string='1005'
 return str(soup).encode()

class ReferenceMetadataTest(unittest.TestCase):
 def fixture(self,root):
  h=support.NormalParticipationIntegrationTest();a=h.fixture(root);rows=h.schedule(a);manifest,descriptors=bundle(root);boot,oldhash=h.bootstrap(root,a,rows);d=json.loads(boot.read_bytes());d.update(reference_manifest_sha256=part.snapshot(manifest),reference_initializers=descriptors,source_pages={r['Startlist']:part.digest(adapted_source(r)) for r in rows});boot.write_bytes(part.encoded(d));return h,a,rows,manifest,descriptors,boot
 def build(self,root,a,rows,m,boot,out):
  sources={r['Startlist']:adapted_source(r) for r in rows};kwargs=dict(schedule=a/'races.csv',men_chrono=a/'men_chrono.csv',ladies_chrono=a/'ladies_chrono.csv',aliases=a/'fis_identity_aliases.csv',as_of=date(2026,12,14),output_root=root/out,fetcher=lambda url:sources[url],participation_reference_manifest=m,participation_reference_manifest_sha256=part.snapshot(m))
  if boot:kwargs.update(participation_bootstrap=boot,participation_bootstrap_sha256=part.snapshot(boot))
  return build_results_update(**kwargs)
 def test_three_normal_batches_initialize_only_first_then_persist_after_finish(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);h,a,rows,m,desc,boot=self.fixture(root);prefix={n:(a/n).read_bytes() for n in part.PRODUCTS[:2]};real=part.reference_starting_state
   with patch.object(part,'reference_starting_state',wraps=real) as construct:
    first=self.build(root,a,rows,m,boot,'first');h.apply(root,a,'first',first);h.commit(a);self.assertEqual(construct.call_count,1)
    firstcp=json.loads((a/part.STATE).read_bytes());state=next(x['state'] for x in firstcp['states'] if x['sex']=='M' and x['canonical_athlete_id']=='5');self.assertEqual(state['experience'],1);self.assertEqual(state['prior_provenance']['source_kind'],'original_historical_reference_initializer')
    with (a/'men_chrono.csv').open() as f:self.assertNotIn('5',{r['ID'] for r in csv.DictReader(f)})
    rows=h.schedule(a,True);second=self.build(root,a,rows,m,None,'second');h.apply(root,a,'second',second);h.commit(a);self.assertEqual(construct.call_count,1)
    rows=rows+[dict(r,Date='12/14/2026',Race='10',Startlist=r['Startlist'].replace('9002','9003').replace('9102','9103')) for r in rows if r['Date']=='12/13/2026'];write_csv(a/'races.csv',list(rows[0]),rows)
    third=self.build(root,a,rows,m,None,'third');h.apply(root,a,'third',third);h.commit(a);self.assertEqual(construct.call_count,1)
   with (a/part.TRANS).open() as f:trans=[json.loads(x) for x in f];actor=[t for t in trans if t['sex']=='M' and t['canonical_athlete_id']=='5']
   self.assertEqual(len(actor),3);self.assertEqual([t['result_status'] for t in actor],['DNF1','FINISHED','FINISHED']);self.assertEqual([t['pre_experience'] for t in actor],[0,1,2]);self.assertEqual(actor[0]['post_ratings'],actor[1]['pre_ratings']);self.assertEqual(actor[1]['post_ratings'],actor[2]['pre_ratings'])
   self.assertTrue(all((a/n).read_bytes().startswith(raw) for n,raw in prefix.items()));noop=self.build(root,a,rows,m,None,'noop');self.assertEqual(noop['status'],'no_changes')
   # Raw B reference metadata NEVER becomes K history/event membership.
   cp=json.loads((a/part.STATE).read_bytes());self.assertFalse(any(e['date']=='2026-03-01' for e in cp['events']));self.assertEqual(sum(r['count'] for r in cp['count_history']['M']),4+5+4+4)
 def test_all_eleven_descriptor_membership_and_seed_guards(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);m,descriptors=bundle(root,tuple(str(n) for n in range(5,16)));b=ref.load_reference_bundle(m,part.snapshot(m));self.assertEqual(len(ref.validate_reference_descriptors(b,descriptors)),11)
   for position in range(11):
    for field,value in [('canonical_athlete_id','999'),('first_event_date','2026-02-01'),('birthday_sha256','d'*64),('seed_raw_row_sha256','d'*64),('seed_record_ordinal',999),('reference_rows',2),('canonical_name','Wrong'),('canonical_nation','CAN')]:
     with self.subTest(position=position,field=field):
      bad=copy.deepcopy(descriptors);bad[position][field]=value
      with self.assertRaises(Exception):ref.validate_reference_descriptors(b,bad)
   for bad in [descriptors[:-1],descriptors+[descriptors[0]]]:
    with self.assertRaises(IncrementalError):ref.validate_reference_descriptors(b,bad)
 def test_missing_malformed_source_and_metadata_hashes_reject(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);m,desc=bundle(root);original=m.read_bytes();csvbytes=(root/'selected-reference.csv').read_bytes()
   for mode in ['manifest_hash','metadata','EOF','source_hash','actor_count','duplicate_row','wrong_sex']:
    with self.subTest(mode=mode):
     m.write_bytes(original);(root/'selected-reference.csv').write_bytes(csvbytes);data=json.loads(original)
     if mode=='manifest_hash':expected='d'*64
     elif mode=='metadata':(root/'selected-reference.csv').write_bytes(csvbytes+b'\n');expected=part.snapshot(m)
     else:
      if mode=='EOF':data['source']['EOF']=False
      elif mode=='source_hash':data['source']['sha256']='bad'
      elif mode=='actor_count':data['actors'][0]['rows']=2
      elif mode=='duplicate_row':(root/'selected-reference.csv').write_bytes(csvbytes+csvbytes.splitlines(keepends=True)[1])
      elif mode=='wrong_sex':(root/'selected-reference.csv').write_bytes(csvbytes.replace(b',M,',b',L,'))
      if mode in ['duplicate_row','wrong_sex']:p=root/'selected-reference.csv';data.update(metadata_sha256=part.snapshot(p),metadata_bytes=p.stat().st_size)
      m.write_bytes(part.encoded(data));expected=part.snapshot(m)
     with self.assertRaises(Exception):ref.load_reference_bundle(m,expected)
 def test_preflight_only_cannot_construct_and_numeric_rejects_observation_bootstrap(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);h,a,rows,m,desc,boot=self.fixture(root);obj=json.loads(boot.read_bytes());obj.update(purpose='read_only_preflight',execution_authorized=False);boot.write_bytes(part.encoded(obj))
   with patch.object(part,'reference_starting_state',side_effect=AssertionError('NO actual reference state')),patch.object(part,'_initial_state',side_effect=AssertionError('NO state')),patch.object(part,'advance_cohort',side_effect=AssertionError('NO ratings')):
    with self.assertRaisesRegex(IncrementalError,'PREFLIGHT-ONLY'):self.build(root,a,rows,m,boot,'numeric-rejected')
    sources={r['Startlist']:adapted_source(r) for r in rows};result=build_results_update(schedule=a/'races.csv',men_chrono=a/'men_chrono.csv',ladies_chrono=a/'ladies_chrono.csv',aliases=a/'fis_identity_aliases.csv',as_of=date(2026,12,13),output_root=root/'observation',fetcher=lambda url:sources[url],participation_bootstrap=boot,participation_bootstrap_sha256=part.snapshot(boot),participation_preflight=True,participation_reference_manifest=m,participation_reference_manifest_sha256=part.snapshot(m));self.assertEqual(result['status'],'preflight')
 def test_existing_primary_cannot_be_reset_by_descriptor(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);h,a,rows,m,descs,boot=self.fixture(root);m,descs=bundle(root,('1',));obj=json.loads(boot.read_bytes());obj.update(reference_initializers=descs,reference_manifest_sha256=part.snapshot(m));boot.write_bytes(part.encoded(obj))
   with self.assertRaisesRegex(IncrementalError,'reset accepted primary'):self.build(root,a,rows,m,boot,'rejected')
 def test_reference_missing_or_changed_after_adoption_rejects_even_noop(self):
  for mode in ['missing','changed']:
   with self.subTest(mode=mode),tempfile.TemporaryDirectory() as d:
    root=Path(d);h,a,rows,m,desc,boot=self.fixture(root);first=self.build(root,a,rows,m,boot,'first');h.apply(root,a,'first',first);h.commit(a)
    if mode=='missing':m.unlink()
    else:(root/'selected-reference.csv').write_bytes((root/'selected-reference.csv').read_bytes()+b'\n')
    with self.assertRaises(Exception):self.build(root,a,rows,m,None,'no-op-rejected')
 def test_rehashed_accepted_checkpoint_cannot_lose_nonfinisher_state(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);h,a,rows,m,desc,boot=self.fixture(root);first=self.build(root,a,rows,m,boot,'first');h.apply(root,a,'first',first);h.commit(a)
   cp=json.loads((a/part.STATE).read_bytes());cp['states']=[r for r in cp['states'] if (r['sex'],r['canonical_athlete_id'])!=('M','5')];cp['state_sha256']=part.digest(part.encoded(cp['states']));(a/part.STATE).write_bytes(part.encoded(cp));h.commit(a)
   with self.assertRaisesRegex(IncrementalError,'member lacks persistent state'):self.build(root,a,rows,m,None,'rejected')
 def test_bootstrap_identity_or_sourcepage_hash_tamper_reject(self):
  for mode in ['identity_inputs','source_pages']:
   with self.subTest(mode=mode),tempfile.TemporaryDirectory() as d:
    root=Path(d);h,a,rows,m,desc,boot=self.fixture(root);obj=json.loads(boot.read_bytes());key=next(iter(obj[mode]));obj[mode][key]='d'*64;boot.write_bytes(part.encoded(obj))
    with patch.object(part,'reference_starting_state',side_effect=AssertionError('must reject before state')):
     with self.assertRaises(IncrementalError):self.build(root,a,rows,m,boot,'tampered')
 def test_selected_reference_path_never_reads_legacy_raw_reference_arguments(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);h,a,rows,m,desc,boot=self.fixture(root);sources={r['Startlist']:adapted_source(r) for r in rows}
   report=build_results_update(schedule=a/'races.csv',men_chrono=a/'men_chrono.csv',ladies_chrono=a/'ladies_chrono.csv',aliases=a/'fis_identity_aliases.csv',as_of=date(2026,12,13),output_root=root/'selected-only',fetcher=lambda url:sources[url],participation_bootstrap=boot,participation_bootstrap_sha256=part.snapshot(boot),participation_reference_manifest=m,participation_reference_manifest_sha256=part.snapshot(m),men_reference=root/'FORBIDDEN-RAW-MISSING-M.csv',ladies_reference=root/'FORBIDDEN-RAW-MISSING-L.csv')
   self.assertEqual(report['status'],'candidate')
 def test_exact_native_code_first_event_conflict_reject(self):
  for field,value in [('fis_competitor_id','9999'),('fis_code','9999'),('first_event_id','FIS:AL:9999')]:
   with self.subTest(field=field),tempfile.TemporaryDirectory() as d:
    root=Path(d);h,a,rows,m,descs,boot=self.fixture(root);obj=json.loads(boot.read_bytes());obj['reference_initializers'][0][field]=value;boot.write_bytes(part.encoded(obj))
    with self.assertRaises(IncrementalError):self.build(root,a,rows,m,boot,'rejected')
