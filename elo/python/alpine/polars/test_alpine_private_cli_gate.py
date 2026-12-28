import json,pathlib,subprocess,sys,tempfile,unittest
from test_alpine_private_candidate import sources,write_csv,sha
ROOT=pathlib.Path(__file__).resolve().parent

class CliGateTests(unittest.TestCase):
 def test_disabled_proposed_descriptor_does_not_read_valid_source_or_create_plan(self):
  with tempfile.TemporaryDirectory() as tmp:
   root=pathlib.Path(tmp);inputs={}
   for role,rows in sources().items():
    p=root/(role+'.csv');write_csv(p,rows);inputs[role]={'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
   d=root/'descriptor.json';d.write_text(json.dumps({'mode':'PROPOSED_PRIVATE_RECONSTRUCTION_PREFLIGHT','execution_authorized':False,'inputs':inputs,'cutoff_exclusive':'2020-01-03'}))
   result=subprocess.run([sys.executable,'-B',str(ROOT/'alpine_private_reconstruction_candidate.py'),'preflight','--descriptor',str(d),'--descriptor-sha256',sha(d),'--output',str(root/'out')],stdout=subprocess.PIPE,stderr=subprocess.PIPE,check=False,timeout=5)
   self.assertEqual(result.returncode,1);self.assertFalse((root/'out').exists())

 def test_explicit_toy_preflight_cli_emits_qualified_plan_without_constructing(self):
  with tempfile.TemporaryDirectory() as tmp:
   root=pathlib.Path(tmp);inputs={}
   for role,rows in sources().items():
    p=root/(role+'.csv');write_csv(p,rows);inputs[role]={'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
   d=root/'descriptor.json';d.write_text(json.dumps({'mode':'PRIVATE_RECONSTRUCTION_PREFLIGHT','execution_authorized':True,'inputs':inputs,'cutoff_exclusive':'2020-01-03'}))
   result=subprocess.run([sys.executable,'-B',str(ROOT/'alpine_private_reconstruction_candidate.py'),'preflight','--descriptor',str(d),'--descriptor-sha256',sha(d),'--output',str(root/'out')],stdout=subprocess.PIPE,stderr=subprocess.PIPE,check=False,timeout=5)
   self.assertEqual(result.returncode,0,result.stderr.decode());report=json.loads((root/'out/PREFLIGHT.json').read_bytes());self.assertTrue(report['construction_pass']);self.assertFalse(report['numerical_construction_performed'])
   self.assertEqual(list((root/'out').glob('pred_*.csv')),[])
