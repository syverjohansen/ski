"""Representative history/features E2E plus concrete source-contract negatives.

Synthetic files/authority are external boundaries only. Normalization/planner,
A reconstruction, B replay, CSV/gzip writer/reload and feature consumer are real.
No model fit, forecast, sampling or scoring is exercised or claimed.
"""
import csv,gzip,hashlib,json,pathlib,subprocess,sys,tempfile,unittest
from copy import deepcopy
from unittest.mock import patch
import alpine_private_reconstruction_candidate as candidate
from alpine_private_reconstruction import plan_sources,digest,FEATURE_COLUMNS
from alpine_private_reconstruction_features import select_private_candidate,query_rows,training_rows,require_full_model_admission
from test_alpine_private_reconstruction import row,sources,HASHES
from test_alpine_private_candidate import sha,write_csv,toy_authority
ROOT=pathlib.Path(__file__).resolve().parent

def binding(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
def prepared(root,src=None,cutoff='2020-01-05'):
 inputs={}
 for role,rows in (src or sources()).items():
  p=root/(role+'.csv');write_csv(p,rows);inputs[role]=binding(p)
 return {'inputs':inputs,'cutoff_exclusive':cutoff}
def cli(mode,descriptor,out):
 d=out.parent/(out.name+'-descriptor.json');d.write_text(json.dumps(descriptor))
 r=subprocess.run([sys.executable,'-B',str(ROOT/'alpine_private_reconstruction_candidate.py'),mode,'--descriptor',str(d),'--descriptor-sha256',sha(d),'--output',str(out)],stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=15,check=False)
 if r.returncode:raise AssertionError((mode,r.returncode,r.stdout.decode(),r.stderr.decode()))
 return r

def load_csv(p):
 with p.open(newline='') as f:return list(csv.DictReader(f))

class ReviewFixTests(unittest.TestCase):
 def test_real_cli_history_features_e2e_duplicates_quarantine_repeat_peer_preservation(self):
  with tempfile.TemporaryDirectory() as tmp:
   root=pathlib.Path(tmp);src=sources()
   # A true exact duplicate keeps both original locators; conflicting target
   # alternatives quarantine the ENTIRE second supplemental event, not a row.
   src['raw'] += [row(1,1,'2020-01-03',11,'raw'),row(3,38,'2020-01-03',11,'raw'),row(3,39,'2020-01-03',11,'raw')]
   src['raw'].append(deepcopy(src['raw'][2]))
   # Unrelated ties/gaps are preserved, not shifted. No-anchor B event is real.
   src['raw'] += [row(4,9,'2020-01-04',12,'raw'),row(5,9,'2020-01-04',12,'raw')]
   src['primary'].append(row(9,0,'2020-01-01',0,Event='Offseason'))
   d=prepared(root,src);before={r:pathlib.Path(b['path']).read_bytes() for r,b in d['inputs'].items()};outputs=[]
   for repeat in (1,2):
    qualified=root/('qualified'+str(repeat));cli('preflight',{'mode':'PRIVATE_RECONSTRUCTION_PREFLIGHT','execution_authorized':True,**d},qualified)
    report=json.loads((qualified/'PREFLIGHT.json').read_bytes());self.assertTrue(report['construction_pass']);self.assertFalse(report['numerical_construction_performed'])
    plan_path=qualified/'qualified-plan.json.gz';plan=json.loads(gzip.decompress(plan_path.read_bytes()))
    bad=next(e for e in plan['events'] if e['date']=='2020-01-03');self.assertIn('CONFLICTING_ACTOR_OBSERVATIONS',bad['quarantine']);self.assertEqual(set(bad['actors']),{'1','3'})
    target=next(o for o in bad['observations'].values() if o['id']=='3');self.assertEqual({v['core']['Place'] for v in target['alternatives'].values()},{'38','39'})
    peer=next(o for o in bad['observations'].values() if o['id']=='1');self.assertEqual(len(next(iter(peer['alternatives'].values()))['locators']),2)
    out=root/('candidate'+str(repeat));cli('construct',{'qualified_plan':binding(plan_path),'operative':toy_authority(root,plan_path)},out)
    manifest=json.loads((out/'manifest.json').read_bytes());self.assertFalse(manifest['model_fit_admitted']);self.assertFalse(manifest['production_default'])
    selected=select_private_candidate(out/'manifest.json',sha(out/'manifest.json'),mode='private-reconstructed-v1',cutoff='2020-01-05')
    train=training_rows(selected,{1:'1',2:'2'});query=query_rows(selected,['1','2','3','4','5','9'])
    self.assertEqual(set(train[0])-{'PrimarySourceRecord','EventQuarantined'},set(query[0]));self.assertTrue(all(train[0][f]==1300.0 for f in FEATURE_COLUMNS))
    self.assertLess(next(r for r in query if r['ID']=='3')['ReconstructedPrior_Elo'],1300.0)
    self.assertTrue(all(next(r for r in query if r['ID']=='9')[f]==1300 for f in FEATURE_COLUMNS))
    with self.assertRaisesRegex(ValueError,'FULL_MODEL_ADMISSION_HOLD'):require_full_model_admission(selected)
    ledger=load_csv(out/'pred_Elo.csv');quarantined=[r for r in ledger if int(r['EventNumber'])==bad['number']]
    self.assertEqual({r['ID'] for r in quarantined},{'1','3'});self.assertTrue(all(r['Applied']=='False' and r['PrivatePre']==r['PrivatePost'] for r in quarantined))
    self.assertTrue(any(r['Ledger']=='reference' and r['PrivatePre']!=r['PrivatePost'] for r in ledger));self.assertTrue(any(r['Ledger']=='supplemental' and r['PrivatePre']!=r['PrivatePost'] for r in ledger))
    idx=[json.loads(line) for line in gzip.decompress((out/'source-index.jsonl.gz').read_bytes()).splitlines()]
    self.assertEqual({(r['role'],r['record'],r['row_sha256']) for r in idx},{(role,n,digest(r)) for role,rows in src.items() for n,r in enumerate(rows,1)})
    # Every peer original field and tie/gap remains bound to the exact original
    # logical source row; source bytes and row order are unchanged on both runs.
    self.assertEqual(before,{r:pathlib.Path(b['path']).read_bytes() for r,b in d['inputs'].items()})
    correspondence=json.loads((out/'source-correspondence.json').read_bytes());self.assertEqual(len(correspondence['events']),sum(plan['counts']['source_event_count_by_role'].values()))
    for name,pin in plan['output_measurements']['metadata'].items():self.assertEqual(binding(out/name)['sha256'],pin['sha256'])
    self.assertLessEqual(sum(p.stat().st_size for p in out.iterdir()),plan['output_upper_bound_bytes'])
    outputs.append({p.name:(gzip.decompress(p.read_bytes()) if p.suffix=='.gz' else p.read_bytes()) for p in out.iterdir() if p.name!='manifest.json'})
   self.assertEqual(outputs[0],outputs[1])

 def test_descriptor_parses_only_authenticated_fd_buffer_and_rejects_replacement(self):
  with tempfile.TemporaryDirectory() as tmp:
   p=pathlib.Path(tmp)/'descriptor';p.write_bytes(b'{"execution_authorized":false}')
   expected=sha(p)
   with patch.object(pathlib.Path,'read_bytes',side_effect=AssertionError('no second descriptor open')):
    self.assertFalse(json.loads(candidate.descriptor_buffer(p,expected))['execution_authorized'])
   opened=candidate.os.open
   def swap(path,flags):
    new=p.with_name('replacement');new.write_bytes(b'{"execution_authorized":true }');new.replace(p)
    return opened(path,flags)
   with patch.object(candidate.os,'open',side_effect=swap):
    with self.assertRaisesRegex(ValueError,'INPUT_FD_TYPE_SIZE|INPUT_FD_BINDING'):candidate.descriptor_buffer(p,expected)

 def test_all_index_integrity_and_combined_caps_fail_before_output(self):
  with tempfile.TemporaryDirectory() as tmp:
   root=pathlib.Path(tmp);d=prepared(root);candidate.preflight(d,root/'qualified');original=root/'qualified/qualified-plan.json.gz'
   base=json.loads(gzip.decompress(original.read_bytes()))
   for label,update,expected in (
    ('compressed',{'bytes':candidate.COMPRESSED_CAP},'COMBINED_COMPRESSED'),
    ('decoded',{'decoded_bytes':candidate.DECODED_CAP},'COMBINED_DECODED'),
    ('hash',{'sha256':'0'*64},'INPUT_EOF_SHA')):
    with self.subTest(label=label):
     plan=deepcopy(base);plan['source_index_binding'].update(update);p=root/(label+'.gz');p.write_bytes(gzip.compress(json.dumps(plan).encode()))
     out=root/(label+'-out')
     with self.assertRaisesRegex(ValueError,expected):candidate.construct(binding(p),out,toy_authority(root,p))
     self.assertFalse(out.exists())
   with self.assertRaisesRegex(ValueError,'DECODE'):candidate.decode_gzip(gzip.compress(b'x'*100),99,'DECODE_OVERFLOW')

 def test_output_bound_covers_metadata_only_query_universe_and_variable_json(self):
  with tempfile.TemporaryDirectory() as tmp:
   root=pathlib.Path(tmp);src=sources()
   for n in range(10,50):src['primary'].append(row(n,0,'2020-01-01',0,Event='Offseason'))
   for r in src['raw']:r['City']='Long quoted "city" '+('\u00e5'*1000)
   d=prepared(root,src);report=candidate.preflight(d,root/'qualified');p=root/'qualified/qualified-plan.json.gz';plan=json.loads(gzip.decompress(p.read_bytes()))
   self.assertEqual(len(plan['pre_cutoff_source_actor_ids']),43);self.assertEqual(report['uncompressed_index_bytes'],len(gzip.decompress((root/'qualified/source-index.jsonl.gz').read_bytes())))
   self.assertLessEqual(report['combined_uncompressed_bytes'],candidate.DECODED_CAP)
   out=root/'out';candidate.construct(binding(p),out,toy_authority(root,p))
   for name,cap in plan['output_measurements']['csv_max_bytes'].items():self.assertLessEqual((out/name).stat().st_size,cap)
   self.assertEqual(len(load_csv(out/'men_query_features.csv')),43)
   self.assertGreater(plan['output_measurements']['metadata']['event-table.json']['bytes'],1000)

 def test_native_and_event_semantics_cannot_be_erased_by_alias(self):
  for field,a,b in (('native_event_id','111','222'),('native_event_domain','FIS','FirstSki'),('MS','0','1'),('Technique','A','B')):
   with self.subTest(field=field):
    src=sources()
    for r in src['primary']:r[field]=a
    src['raw'] += [dict(r,Race='88',**{field:b}) for r in src['primary']]
    plan=plan_sources(src,HASHES,'2025-01-01')
    self.assertEqual(plan['counts']['exact_cross_source_aliases'],0)
    self.assertTrue(all(e['quarantine'] for e in plan['events'] if e['date']=='2020-01-01'))

 def test_complete_correspondence_distinguishes_alias_candidate_and_primary_only(self):
  src=sources();src['raw'] += [dict(r,Race='88') for r in src['primary']]
  src['primary'] += [row(6,1,'2020-01-04',3),row(7,2,'2020-01-04',3)]
  src['raw'] += [dict(src['primary'][-2],Race='90',Place='2')]
  src['primary'] += [row(8,1,'2020-01-05',4)]
  plan=plan_sources(src,HASHES,'2025-01-01');ledger=plan['correspondence_ledger'];classes={r['classification'] for r in ledger}
  self.assertTrue({'EXACT_RAW_ALIAS','PRIMARY_WITH_EXACT_RAW_ALIAS','RAW_WITHOUT_COUNTERPART','UNALIASED_SHARED_ACTOR_CONTEXT_CANDIDATE','PRIMARY_ONLY_REFERENCE'}<=classes)
  self.assertEqual(sum(plan['counts']['correspondence_classes'].values()),len(plan['all_source_events']));self.assertEqual(plan['counts']['nonexact_shared_actor_context_pairs'],1)
  only=next(e for e in plan['events'] if e['date']=='2020-01-05');self.assertEqual(only['quarantine'],set())


 def test_mixed_actor_event_semantics_hold_before_alias_in_either_row_order(self):
  for field in ('MS','Technique'):
   for reverse in (False,True):
    with self.subTest(field=field,reverse=reverse):
     src=sources()
     for r in src['primary']:r[field]='A'
     mixed=[dict(r,Race='88') for r in src['primary']];mixed[1][field]='B'
     src['raw']+=list(reversed(mixed)) if reverse else mixed
     plan=plan_sources(src,HASHES,'2025-01-01')
     self.assertEqual(plan['counts']['exact_cross_source_aliases'],0)
     raw=next(e for e in plan['events'] if e['role']=='raw' and e['date']=='2020-01-01')
     self.assertIsNone(raw['event_semantics']);self.assertEqual({v[field] for v in raw['event_semantic_variants'].values()},{'A','B'})
     self.assertIn('INCONSISTENT_SOURCE_EVENT_SEMANTICS',raw['quarantine'])
     self.assertTrue(all(e['quarantine'] for e in plan['events'] if e['date']=='2020-01-01'))
     record=next(c for c in plan['correspondence_ledger'] if c['source_event']==raw['key'])
     self.assertIsNone(record['event_semantics']);self.assertEqual(record['event_semantic_variants'],raw['event_semantic_variants'])
