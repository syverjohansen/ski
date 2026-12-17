"""Execute candidate caller control flow on supplied frames/state/update stubs only."""
import ast,copy,hashlib,json,unittest
from pathlib import Path
from collections import Counter,defaultdict
from types import SimpleNamespace
from contextlib import redirect_stdout
from io import StringIO
from cross_country_frequency_k import STREAMS,STREAM_TO_ELO
from test_cross_country_frequency_k_census import row,stream_includes
from cross_country_frequency_k_receipts import historical_receipt,incremental_receipt
ROOT=Path(__file__).parent
CALLERS=ROOT/'candidate' if (ROOT/'candidate').is_dir() else ROOT
AUTH=dict(horizon=('2020-01-01','2026-01-01'),container_sha256='a'*64,selector_sha256='b'*64)
def _ast_digest(node):
 # ast.dump changed empty-field formatting in Python 3.13+. Bind semantic
 # fields explicitly so the same source guard works on CI 3.12 and newer.
 def encode(value):
  if isinstance(value,ast.AST):
   return {'node':type(value).__name__,'fields':{k:encode(v) for k,v in ast.iter_fields(value) if v is not None and v!=[]}}
  if isinstance(value,list):return [encode(v) for v in value]
  if value is Ellipsis:return {'literal':'Ellipsis'}
  return value
 return hashlib.sha256(json.dumps(encode(node),sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()).hexdigest()
class Expr:
 def __init__(self,f):self.f=f
 def __eq__(self,v):return Expr(lambda r:self.f(r)==v)
 def __ne__(self,v):return Expr(lambda r:self.f(r)!=v)
 def __and__(self,b):return Expr(lambda r:self.f(r) and b.f(r))
 def __or__(self,b):return Expr(lambda r:self.f(r) or b.f(r))
class Column(list):
 def unique(self):return list(dict.fromkeys(self))
class Frame:
 writes=[]
 def __init__(self,rows=()):self.rows=copy.deepcopy(list(rows))
 @property
 def columns(self):return list(self.rows[0]) if self.rows else []
 def filter(self,x):return Frame([r for r in self.rows if x.f(r)])
 def __getitem__(self,k):return Column(r[k] for r in self.rows)
 def clone(self):return Frame(self.rows)
 def select(self,keys):return Frame([{k:r[k] for k in keys} for r in self.rows])
 def to_dicts(self):return copy.deepcopy(self.rows)
 def write_csv(self,path):self.writes.append((path,self.to_dicts()))
PL=SimpleNamespace(DataFrame=Frame,col=lambda k:Expr(lambda r:r[k]))
def load_functions(path,names,env):
 tree=ast.parse(path.read_text());nodes=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names]
 exec(compile(ast.Module(body=nodes,type_ignores=[]),str(path),'exec'),env)
 return env

def recipes():
 # Supplied caller registration, executed through actual source selectors.
 route={'Overall':[], 'Sprint':[('distance','Sprint')], 'Distance':[('distance','Distance')],
 'Sprint_C':[('distance','Sprint'),('technique','C')], 'Sprint_F':[('distance','Sprint'),('technique','F')],
 'Distance_C':[('distance','Distance'),('technique','C')], 'Distance_F':[('distance','Distance'),('technique','F')],
 'Classic':[('technique','C')], 'Freestyle':[('technique','F')]}
 return {k:[('relay',0)]+v for k,v in route.items()}
def supplied(sex='L'):
 return [row(race=i,actor=j,distance=d,tech=t)|{'Sex':sex}
 for i,(d,t) in enumerate((('Sprint','C'),('Sprint','F'),('10','C'),('10','F'),('0','N/A')),1) for j in (1,2)]
def historical_env(rows):
 calls=[]
 def sex(_frame,value):calls.append(('load',value));return Frame(rows)
 def elo(df):calls.append(('elo',df.to_dicts()));return df
 env=dict(pl=PL,sex=sex,elo=elo,time=SimpleNamespace(time=lambda:0),start_time=0)
 load_functions(CALLERS/'elo.py',{'relay','distance','technique','handle_value','run_history'},env)
 return env,calls

def incremental_env(history):
 calls=[]
 names={str(r['ID']) for r in history if 'ID'in r}
 def load(*a):
  calls.append('load');return [],{i:SimpleNamespace(name='Actor'+i,nation='NOR',birthday='',experience=0,ratings={s:1300. for s in STREAM_TO_ELO.values()}) for i in names},copy.deepcopy(history)
 def update(previous,places,k):calls.append(('update',k));return list(previous) # scientific update intentionally stubbed
 env=dict(Path=Path,Counter=Counter,defaultdict=defaultdict,STREAMS=tuple(STREAM_TO_ELO.values()),
 PREVIOUS_COLUMNS={s:'P'+s for s in STREAM_TO_ELO.values()},load_starting_states=load,
 add_prediction_starting_states=lambda **kw:{},stream_includes=stream_includes,update_ratings=update,
 EloReplayError=ValueError,_event_for=lambda r:'World Cup',_age_on=lambda *a:0.)
 load_functions(CALLERS/'cross_country_results_elo_replay.py',{'calculate_k_factors','replay_sex'},env)
 return env,calls

def candidate(actor=1):
 return dict(sex='L',season='2026',race='99',date='2025-11-01',place=str(actor),canonical_athlete_id=str(actor),canonical_name='Actor'+str(actor),distance='Sprint',technique='C',city='Test',country='NOR',mass_start='0')
class IntegrationTests(unittest.TestCase):
 def hist(self,enabled=True,rows=None,request_change=None,data=None):
  rows=supplied() if rows is None else rows;env,calls=historical_env(rows);sink=[]
  req=AUTH|dict(recipes=recipes(),current_stream='Overall',emit=sink.append)
  if request_change:request_change(req)
  Frame.writes=[]
  with redirect_stdout(StringIO()):env['run_history'](data or {'sex':'L','relay':0},census_request=req if enabled else None)
  return calls,sink,copy.deepcopy(Frame.writes)
 def inc(self,enabled=True,history=None,candidates=None,request_change=None):
  h=supplied() if history is None else history;env,calls=incremental_env(h);sink=[];req=AUTH|dict(emit=sink.append)
  if request_change:request_change(req)
  result=env['replay_sex'](sex='L',candidates=[candidate(1),candidate(2)] if candidates is None else candidates,chrono=Path('/not-opened/chrono'),season=2026,census_request=req if enabled else None)
  return result,calls,sink
 def test_historical_actual_controlflow_output_identity(self):
  a,_,wa=self.hist(False);b,s,wb=self.hist();self.assertEqual(a,b);self.assertEqual(wa,wb);self.assertEqual(len(s),1);self.assertEqual([x[0] for x in b],['load','elo'])
 def test_historical_all9_actual_filters_and_native_keys(self):
  _,s,_=self.hist();c=s[0]['seasons'][0];self.assertEqual(c.contexts['Overall'],5);self.assertTrue(all(c.entries[k]==2*c.contexts[k] for k in STREAMS));self.assertEqual(c.contexts['Classic'],2);self.assertEqual(c.contexts['Distance_C'],1);self.assertEqual(c.last_result_day,'2025-01-01')
 def test_historical_sex_separate(self):
  _,s,_=self.hist(rows=supplied('M'),data={'sex':'M','relay':0});self.assertEqual(s[0]['seasons'][0].sex,'M')
 def test_incremental_actual_controlflow_output_K_identity(self):
  a,ca,_=self.inc(False);b,cb,s=self.inc();self.assertEqual(a,b);self.assertEqual(ca,cb);self.assertEqual(ca.count('load'),1);self.assertTrue(any(isinstance(x,tuple) for x in ca));self.assertFalse(s[0]['receipt']['applied'])
 def test_actual_selector_mismatch_retained(self):
  _,h,_=self.hist();_,_,i=self.inc();self.assertEqual(h[0]['seasons'][0].contexts['Classic'],2);self.assertEqual(i[0]['seasons'][0].contexts['Classic'],3);self.assertFalse(i[0]['receipt']['K_application_allowed'])
 def test_no_event_actual_flow_not_min_empty(self):
  a,ca,_=self.inc(False,candidates=[]);b,cb,s=self.inc(candidates=[]);self.assertEqual(a,b);self.assertEqual(ca,cb);self.assertEqual(s[0]['receipt']['status'],'UNSUPPORTED_NO_EVENT_QUERY_DAY')
 def test_empty_prior_no_fake_snapshot(self):
  _,_,s=self.inc(history=[],candidates=[]);self.assertEqual(s[0]['seasons'],())
 def test_nonempty_event_empty_prior_no_fake_snapshot(self):
  sink=[];incremental_receipt([], [candidate()], 'L',2026,AUTH|{'emit':sink.append},stream_includes);self.assertEqual(sink[0]['receipt']['status'],'UNSUPPORTED_EMPTY_CENSUS')
 def test_current_append_no_count_change(self):
  _,_,a=self.inc();_,_,b=self.inc(history=supplied()+[row(season=2026,race=80,day='2025-10-30')]);self.assertEqual(a[0]['seasons'],b[0]['seasons'])
 def test_rating_and_model_metadata_not_forwarded(self):
  h=[r|{'Elo':object(),'Pelo':object(),'Birthday':object(),'Place':object()} for r in supplied()];_,_,s=self.inc(history=h);self.assertEqual(s[0]['seasons'][0].entries['Overall'],10)
 def test_synthetic_excluded_literal_only(self):
  _,_,s=self.inc(history=supplied()+[{'Event':'Offseason','Date':'synthetic datetime'}]);self.assertEqual(s[0]['receipt']['excluded_Offseason_marker_rows'],1)
 def test_bad_date_or_horizon_rejected(self):
  with self.assertRaises(ValueError):self.hist(rows=[row(day='2019-01-01')])
 def test_duplicate_members_source_occurrences_preserved(self):
  _,_,sink=self.inc(history=supplied()+[supplied()[0]])
  self.assertEqual(sink[0]['seasons'][0].entries['Overall'],11)
  self.assertEqual(sink[0]['seasons'][0].contexts['Overall'],5)
 def test_missing_all9_rejected(self):
  with self.assertRaises(ValueError):self.hist(request_change=lambda r:r['recipes'].pop('Classic'))
 def test_recipe_reload_forbidden(self):
  with self.assertRaises(ValueError):self.hist(request_change=lambda r:r['recipes']['Overall'].append(('sex','L')))
 def test_current_recipe_authority_rejected(self):
  with self.assertRaises(ValueError):self.hist(request_change=lambda r:r['recipes'].__setitem__('Overall',[]))
 def test_content_vs_container_authority(self):
  _,s,_=self.hist();c=s[0]['seasons'][0];self.assertNotEqual(c.source_sha256,'a'*64);r=s[0]['receipt'];self.assertEqual(r['entry_reference_max_by_stream']['Overall'],10);self.assertEqual(r['reference_seasons'],[2025])
 def test_no_input_mutation(self):
  h=supplied();b=copy.deepcopy(h);self.hist(rows=h);self.inc(history=h);self.assertEqual(h,b)
 def test_fail_missing_materialization_authority(self):
  with self.assertRaises(ValueError):self.inc(request_change=lambda r:r.pop('container_sha256'))
 def test_querydate_canonical(self):
  with self.assertRaises(ValueError):incremental_receipt([], [candidate()|{'date':'20251101'}], 'L',2026,AUTH|{'emit':lambda r:None},stream_includes)
 def test_caller_contains_no_new_IO(self):
  t=ast.parse((ROOT/'cross_country_frequency_k_receipts.py').read_text())
  forbidden={'open','read_csv','read_bytes','load_starting_states','update_ratings','historical_k','predictive_k','urlopen'}
  self.assertFalse([n for n in ast.walk(t) if isinstance(n,ast.Call) and ((isinstance(n.func,ast.Name) and n.func.id in forbidden) or (isinstance(n.func,ast.Attribute) and n.func.attr in forbidden))])
 def test_historical_empty_receipt_not_invented_snapshot(self):
  _,sink,_=self.hist(rows=[]);self.assertEqual(sink[0]['seasons'],());self.assertEqual(sink[0]['receipt']['status'],'UNSUPPORTED_EMPTY_CENSUS')
 def test_literal_Distance_global_branch_preserved(self):
  rr=supplied()+[row(race=6,distance='Distance',tech='C')]
  _,sink,_=self.hist(rows=rr);self.assertEqual(sink[0]['seasons'][0].contexts['Distance'],1)
  self.assertEqual(sink[0]['seasons'][0].contexts['Distance_C'],1)
 def test_missing_prior_source_metadata_rejected(self):
  rr=supplied();del rr[0]['Technique']
  with self.assertRaises(KeyError):self.inc(history=rr)
 def test_optional_context_city_conflicts_rejected(self):
  rr=supplied();rr[0]['City']='A';rr[1]['City']='B'
  with self.assertRaises(ValueError):self.inc(history=rr)
 def test_optional_context_metadata_preserved(self):
  rr=[r|{'City':'Test','MS':0} for r in supplied()];_,sink,_=self.hist(rows=rr)
  contexts=sink[0]['receipt']['season_content_bindings'][0]['payload']['contexts']
  self.assertTrue(all(c['metadata']['City']=='Test' and c['metadata']['MS']==0 for c in contexts))
 def test_portable_AST_binding_detects_semantic_change(self):
  self.assertEqual(_ast_digest(ast.parse('x=1')), _ast_digest(ast.parse('x = 1 # formatting only')))
  self.assertNotEqual(_ast_digest(ast.parse('x=1')), _ast_digest(ast.parse('x=2')))
  self.assertNotEqual(_ast_digest(ast.parse('x=[1]')), _ast_digest(ast.parse('x=[]')))
 def test_default_incremental_AST_identity(self):
  new=ast.parse((CALLERS/'cross_country_results_elo_replay.py').read_text())
  fn=next(n for n in new.body if isinstance(n,ast.FunctionDef) and n.name=='replay_sex');fn.args.kwonlyargs.pop();fn.args.kw_defaults.pop()
  fn.body=[n for n in fn.body if not(isinstance(n,ast.If) and ast.unparse(n.test)=='census_request is not None')]
  parent=next(n for n in new.body if isinstance(n,ast.FunctionDef) and n.name=='replay_results');parent.args.kwonlyargs.pop();parent.args.kw_defaults.pop()
  class StripParent(ast.NodeTransformer):
   def visit_If(self,node):
    if ast.unparse(node.test)=='census_requests is not None':return None
    return self.generic_visit(node)
   def visit_Assign(self,node):
    if any(isinstance(t,ast.Name) and t.id=='_census_kwargs' for t in node.targets):return None
    return self.generic_visit(node)
   def visit_Call(self,node):
    node.keywords=[k for k in node.keywords if not(k.arg is None and isinstance(k.value,ast.Name) and k.value.id=='_census_kwargs')]
    return self.generic_visit(node)
  StripParent().visit(parent)
  self.assertEqual(_ast_digest(new),'bec3f80b9bfd25221e7ed6d5008bb7b813a475693e788c3c13e2e3bc7d0c951a')
 def test_historical_parent_AST_preserved_after_unwrapping_hook(self):
  new=ast.parse((CALLERS/'elo.py').read_text())
  fn=next(n for n in new.body if isinstance(n,ast.FunctionDef) and n.name=='run_history')
  class Strip(ast.NodeTransformer):
   def visit_If(self,node):
    if ast.unparse(node.test)=='census_request is not None':return None
    return self.generic_visit(node)
   def visit_Assign(self,node):
    if any(isinstance(t,ast.Name) and t.id.startswith('_census_') for t in node.targets):return None
    return node
  fn=Strip().visit(fn)
  parent_ast=ast.Module(body=fn.body,type_ignores=[])
  self.assertEqual(_ast_digest(parent_ast),'df516dcea940b15ea941337459d4b0a3798bde261e52851d4329eb71f30b3e01')
  prefix=new.body[:next(i for i,n in enumerate(new.body) if isinstance(n,ast.FunctionDef) and n.name=='run_history')]
  self.assertEqual(_ast_digest(ast.Module(body=prefix,type_ignores=[])),'0fe7ccac4888347b38139f8efc2853f5dbb4cf5411bcab6d2721da8c858154e2')
class ParentTests(unittest.TestCase):
 def parent(self,enabled):
  from unittest.mock import patch
  env,calls=incremental_env(supplied());sinks={'M':[],'L':[]};writes=[];reads=[]
  def load(path,season):
   calls.append('load');sex='M' if path.name=='men' else 'L';rr=supplied(sex)
   ids={str(r['ID']) for r in rr}
   return [],{i:SimpleNamespace(name='Actor'+i,nation='NOR',birthday='',experience=0,ratings={s:1300. for s in STREAM_TO_ELO.values()}) for i in ids},rr
  env.update(load_starting_states=load,hashlib=hashlib,json=json,BASE_ELO=1300,ROLLOVER_DISCOUNT=.85,
   _validate_output_dir=lambda path,inputs:path,_read_rows=lambda path:([],[candidate(1),candidate(2),candidate(1)|{'sex':'M'},candidate(2)|{'sex':'M'}]),
   _validate_candidates=lambda rows:2026,_atomic_text=lambda path,text:writes.append((str(path),text)),_csv_text=lambda rows,fields:json.dumps(rows,sort_keys=True))
  load_functions(CALLERS/'cross_country_results_elo_replay.py',{'replay_results'},env)
  def read(path):reads.append(str(path));return path.name.encode()
  req={sex:dict(horizon=AUTH['horizon'],selector_sha256=AUTH['selector_sha256'],emit=sinks[sex].append) for sex in ('L','M')}
  with patch.object(Path,'read_bytes',read):
   report=env['replay_results'](mapped_results=Path('/fake/results'),men_chrono=Path('/fake/men'),ladies_chrono=Path('/fake/ladies'),output_dir=Path('/fake/output'),census_requests=req if enabled else None)
  return report,calls,writes,reads,sinks
 def test_actual_parent_no_extra_load_hash_write_or_K(self):
  a=self.parent(False);b=self.parent(True);self.assertEqual(a[:4],b[:4]);self.assertEqual(b[1].count('load'),2)
  self.assertEqual([len(b[4][s]) for s in ('L','M')],[1,1])
 def test_parent_authoritative_container_existing_hash(self):
  report,_,_,_,sinks=self.parent(True)
  for sex,key in (('L','ladies_chrono'),('M','men_chrono')):
   receipt=sinks[sex][0]['receipt'];self.assertEqual(receipt['reference_horizon']['container_sha256'],report['source_sha256'][key]);self.assertEqual(receipt['count_summary'][0]['sex'],sex)
 def test_parent_cannot_override_container_hash(self):
  from cross_country_frequency_k_receipts import bind_existing_container
  req={s:dict(horizon=AUTH['horizon'],selector_sha256='b'*64,emit=lambda r:None) for s in ('L','M')}
  req['L']['container_sha256']='c'*64
  with self.assertRaises(ValueError):bind_existing_container(req,'L','a'*64)
if __name__=='__main__':unittest.main()
