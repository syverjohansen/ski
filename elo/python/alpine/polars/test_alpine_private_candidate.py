import csv,hashlib,json,pathlib,tempfile,unittest
from alpine_private_reconstruction_candidate import preflight,construct
from alpine_private_reconstruction import STREAMS,VERSION,FEATURES
from alpine_private_reconstruction_features import select_private_candidate,query_rows,training_rows,require_full_model_admission
from test_alpine_private_reconstruction import sources

ROOT=pathlib.Path(__file__).resolve().parent

def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def write_csv(path,rows):
 with path.open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)

def toy_authority(root,plan):
 # Synthetic authority tests source gates only; NOT any real E or execution grant.
 manifest=root/'toy-source-manifest.json';manifest.write_text(json.dumps({'files':{'source/'+n:{'sha256':sha(ROOT/n)} for n in ('alpine_private_reconstruction_candidate.py','alpine_private_reconstruction.py','alpine_private_reconstruction_kernels.py','alpine_private_reconstruction_features.py')}}))
 verdict=root/'toy-verdict.json';verdict.write_text(json.dumps({'status':'TEST_ONLY_SOURCE_STATUS','reviewed_manifest_sha256':sha(manifest)}))
 bind=lambda p:{'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
 return {'operation':'PRIVATE_RECONSTRUCTION','execution_authorized':True,'E_verdict':bind(verdict),'E_positive_status':'TEST_ONLY_SOURCE_STATUS','E_status_key':'status','E_manifest_key':'reviewed_manifest_sha256','source_manifest':bind(manifest),'qualified_plan_sha256':sha(plan)}

class CandidateTests(unittest.TestCase):
 def test_tiny_real_preflight_construct_and_paired_feature_provider(self):
  with tempfile.TemporaryDirectory() as tmp:
   root=pathlib.Path(tmp);src=sources();inputs={}
   for role,rows in src.items():
    p=root/(role+'.csv');write_csv(p,rows);inputs[role]={'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
   original={r:pathlib.Path(v['path']).read_bytes() for r,v in inputs.items()}
   report=preflight({'inputs':inputs,'cutoff_exclusive':'2020-01-03'},root/'qualified');self.assertTrue(report['construction_pass'])
   plan=root/'qualified/qualified-plan.json.gz';manifest=construct({'path':str(plan),'bytes':plan.stat().st_size,'sha256':sha(plan)},root/'candidate',toy_authority(root,plan))
   self.assertEqual(manifest['version'],VERSION);self.assertEqual(manifest['output_counts']['original_primary_competitive_feature_rows'],2)
   self.assertEqual(len([p for p in (root/'candidate').glob('pred_*.csv')]),8)
   mf=root/'candidate/manifest.json';selected=select_private_candidate(mf,sha(mf),mode='private-reconstructed-v1',cutoff='2020-01-03')
   q=query_rows(selected,['1','2','3']);self.assertEqual([r['ID'] for r in q],['1','2','3'])
   t=training_rows(selected,{1:'1',2:'2'});self.assertEqual(set(t[0]) - {'PrimarySourceRecord','EventQuarantined'},set(q[0]))
   with self.assertRaisesRegex(ValueError,'UNKNOWN_CANONICAL_ID'):query_rows(selected,['1','999'])
   with self.assertRaisesRegex(ValueError,'FULL_PRIMARY_TRAIN_COHORT'):training_rows(selected,{1:'1'})
   with self.assertRaisesRegex(ValueError,'FULL_MODEL_ADMISSION_HOLD'):require_full_model_admission(selected)
   with self.assertRaises(ValueError):select_private_candidate(mf,sha(mf),mode='recorded-v1',cutoff='2020-01-03')
   self.assertEqual(original,{r:pathlib.Path(v['path']).read_bytes() for r,v in inputs.items()})

 def test_no_construction_on_missing_operative_or_mutated_plan(self):
  with tempfile.TemporaryDirectory() as tmp:
   root=pathlib.Path(tmp);plan=root/'fake';plan.write_bytes(b'notplan')
   with self.assertRaisesRegex(ValueError,'EXPLICIT_CONSTRUCTION_OPERATIVE'):construct({'path':str(plan),'bytes':plan.stat().st_size,'sha256':sha(plan)},root/'out',{})

 def test_incorrect_source_hash_fails_before_plan_and_arithmetic(self):
  with tempfile.TemporaryDirectory() as tmp:
   root=pathlib.Path(tmp);src=sources();inputs={}
   for role,rows in src.items():
    p=root/(role+'.csv');write_csv(p,rows);inputs[role]={'path':str(p),'bytes':p.stat().st_size,'sha256':'0'*64}
   with self.assertRaisesRegex(ValueError,'INPUT_EOF_SHA'):preflight({'inputs':inputs,'cutoff_exclusive':'2020-01-03'},root/'out')
   self.assertFalse((root/'out').exists())
