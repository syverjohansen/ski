"""Two-stage PRIVATE reconstruction candidate; no fitting/scoring/publication.

Preflight authenticates retained raw+primary, creates a compressed qualified
source plan and metadata before arithmetic. Construction consumes the pinned
plan ONLY with an externally approved operative; no original-input reread.
"""
import argparse,csv,gzip,hashlib,io,json,os,pathlib,stat,sys
from alpine_private_reconstruction import plan_sources,reconstruct,STREAMS,FEATURE_COLUMNS,VERSION,FEATURES,BASE,private_season,roll,require


def sha(path):
 h=hashlib.sha256()
 with path.open('rb') as f:
  for chunk in iter(lambda:f.read(1024*1024),b''):h.update(chunk)
 return h.hexdigest()
def stat_id(s):return (s.st_dev,s.st_ino,s.st_mode,s.st_size,s.st_mtime_ns,s.st_ctime_ns)
COMPRESSED_CAP=64*1024**2
DECODED_CAP=256*1024**2
OUTPUT_CAP=256*1024**2
MANIFEST_CAP=1024**2
DESCRIPTOR_CAP=1024**2

def read_bound(item):
 require(type(item['bytes']) is int and item['bytes']>=0,'INPUT_SIZE_TYPE')
 p=pathlib.Path(item['path']);named=p.lstat();fd=os.open(p,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
 with os.fdopen(fd,'rb',buffering=0) as f:
  before=os.fstat(f.fileno());require(stat.S_ISREG(before.st_mode) and stat_id(before)==stat_id(named) and before.st_size==item['bytes'],'INPUT_FD_TYPE_SIZE')
  if 'stat_identity' in item:require(list(stat_id(before))==item['stat_identity'],'INPUT_FD_BINDING')
  h=hashlib.sha256();chunks=[];count=0
  while True:
   b=f.read(1024*1024)
   if not b:break
   count+=len(b);require(count<=item['bytes'],'INPUT_EXTRA_BYTES');h.update(b);chunks.append(b)
  require(count==item['bytes'] and h.hexdigest()==item['sha256'],'INPUT_EOF_SHA')
  require(stat_id(before)==stat_id(os.fstat(f.fileno()))==stat_id(p.lstat()),'INPUT_CHANGED')
 return b''.join(chunks)
def row_source(raw):
 with io.StringIO(raw.decode('utf-8-sig'),newline='') as f:
  reader=csv.DictReader(f);require(reader.fieldnames and len(reader.fieldnames)==len(set(reader.fieldnames)),'HEADER')
  for row in reader:
   require(None not in row and all(v is not None for v in row.values()),'RECORD_SHAPE');yield row



def descriptor_buffer(path,expected_sha):
 # lstat supplies a size ceiling only; read_bound ties it to the opened FD and
 # verifies the single buffer subsequently parsed. Never hash then reopen.
 observed=path.lstat();require(observed.st_size<=DESCRIPTOR_CAP,'DESCRIPTOR_CAP')
 return read_bound({'path':str(path),'bytes':observed.st_size,'sha256':expected_sha,'stat_identity':list(stat_id(observed))})

def decode_gzip(raw,ceiling,code):
 require(type(ceiling) is int and 0<=ceiling<=DECODED_CAP,'DECODED_CEILING')
 with gzip.GzipFile(fileobj=io.BytesIO(raw)) as f:decoded=f.read(ceiling+1)
 require(len(decoded)<=ceiling,code)
 return decoded

def metadata_bytes(plan):
 table=[{k:e[k] for k in ('number','key','role','context','date','season','race','discipline','native_identity','event_semantics','event_semantic_variants','source_events','quarantine','warnings')} for e in plan['events']]
 return {'event-table.json':(json.dumps(table,sort_keys=True,default=lambda x:sorted(x),separators=(',',':'))+'\n').encode(),
         'source-correspondence.json':(json.dumps({'contract':plan['correspondence_contract'],'events':plan['correspondence_ledger']},sort_keys=True,separators=(',',':'))+'\n').encode()}

def csv_headers():
 headers={'pred_'+s.replace(' ','_')+'.csv':['Ledger','EventNumber','ID','PrivatePre','PrivatePost','Applied'] for s in STREAMS}
 headers.update({'men_event_features.csv':['EventNumber','ID']+FEATURE_COLUMNS,
 'men_training_features.csv':['PrimarySourceRecord','EventNumber','ID','EventQuarantined']+FEATURE_COLUMNS,
 'men_daily_states.csv':['Date','PrivateSeason','ID','ExcludedSourceEventsToDate','PrivateReferenceMember']+['ReconstructedEndDate_'+s for s in STREAMS],
 'men_query_features.csv':['AsOfExclusive','ID','SourceInitialization']+FEATURE_COLUMNS})
 return headers

def csv_output_bounds(plan):
 # All dynamic CSV strings are canonical decimal IDs/dates/integers, fixed
 # ASCII labels, booleans and finite float repr (<=32 bytes). No source names
 # or event text enters CSV; variable JSON metadata is serialized/measured.
 events=plan['events'];features=sum(len(e['actors']) for e in events)
 actor_width=max(map(len,plan['pre_cutoff_source_actor_ids']),default=1)
 event_width=len(str(max(len(events),1)));count_width=len(str(max(len(events),1)))
 ordinal_width=len(str(max(plan['counts'][r+'_source_rows'] for r in ('raw','primary'))))
 training=sum(len(v['locators']) for e in events if e['role']=='primary' for ob in e['observations'].values() for v in ob['alternatives'].values())
 def row(widths):return sum(widths)+len(widths)-1+2
 widths={name:row([12,event_width,actor_width,32,32,5]) for name in csv_headers() if name.startswith('pred_')}
 counts={'pred_'+s.replace(' ','_')+'.csv':sum(len(e['actors']) for e in events if STREAMS[s] is None or e['discipline'] in STREAMS[s]) for s in STREAMS}
 widths.update({'men_event_features.csv':row([event_width,actor_width]+[32]*8),
 'men_training_features.csv':row([ordinal_width,event_width,actor_width,5]+[32]*8),
 'men_daily_states.csv':row([10,max((len(str(e['season'])) for e in events),default=5),actor_width,count_width,5]+[32]*8),
 'men_query_features.csv':row([10,actor_width,max(len('source_metadata_only_base1300'),len('reconstructed_prior_date_state'))]+[32]*8)})
 counts.update({'men_event_features.csv':features,'men_training_features.csv':training,'men_daily_states.csv':features,'men_query_features.csv':len(plan['pre_cutoff_source_actor_ids'])})
 bounds={}
 for name,header in csv_headers().items():
  text=io.StringIO(newline='');csv.writer(text).writerow(header)
  bounds[name]=len(text.getvalue().encode())+counts[name]*widths[name]
 return bounds

def output_measurements(plan):
 metadata=metadata_bytes(plan);csv_bounds=csv_output_bounds(plan)
 return {'csv_max_bytes':csv_bounds,'metadata':{n:{'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()} for n,b in metadata.items()},'source_index_compressed_bytes':plan['source_index_binding']['bytes'],'manifest_max_bytes':MANIFEST_CAP,'total_max_bytes':sum(csv_bounds.values())+sum(len(b) for b in metadata.values())+plan['source_index_binding']['bytes']+MANIFEST_CAP}

class BoundedCsvFile:
 def __init__(self,handle,ceiling):self.handle=handle;self.ceiling=ceiling;self.bytes=0
 def write(self,text):
  self.bytes+=len(text.encode('utf-8'));require(self.bytes<=self.ceiling,'CSV_OUTPUT_PROVED_BOUND');return self.handle.write(text)
 def close(self):self.handle.close()


def preflight(descriptor,out):
 require(set(descriptor['inputs'])=={'raw','primary'},'TWO_RETAINED_RESULT_ROLES_ONLY')
 require(sum(i['bytes'] for i in descriptor['inputs'].values())<=64*1024**2,'PREFLIGHT_INPUT_CAP')
 blobs={r:read_bound(i) for r,i in descriptor['inputs'].items()}
 overlay=None
 if descriptor.get('official_overlay'):
  item=descriptor['official_overlay'];overlay=json.loads(read_bound(item))
 out.mkdir(exist_ok=False)
 plan=plan_sources({r:row_source(b) for r,b in blobs.items()},{r:i['sha256'] for r,i in descriptor['inputs'].items()},descriptor['cutoff_exclusive'],overlay)
 plan['input_bindings']=descriptor['inputs'];plan['cutoff_exclusive']=descriptor['cutoff_exclusive'];plan['official_overlay_binding']=descriptor.get('official_overlay')
 # Names/nations are needed for exact source correspondence checks above, not
 # for replay. Full source values remain bound by original SHA+record+rowSHA.
 # Strip them from the private replay plan rather than emitting a personal dump.
 for e in plan['all_source_events'].values():
  for ob in e['observations'].values():
   for v in ob['alternatives'].values():
    for name in ('Skier','Nation'):v['core'].pop(name,None)
 index_path=out/'source-index.jsonl.gz'
 decoded_index_bytes=0
 with gzip.open(index_path,'wb',compresslevel=1) as f:
  for row in plan.pop('source_index'):
   b=(json.dumps(row,sort_keys=True,separators=(',',':'))+'\n').encode();decoded_index_bytes+=len(b);require(decoded_index_bytes<=DECODED_CAP,'DECODED_INDEX_CAP');f.write(b)
 plan['source_index_binding']={'path':str(index_path.resolve()),'bytes':index_path.stat().st_size,'sha256':sha(index_path),'decoded_bytes':decoded_index_bytes}
 plan['source_index_rows']=plan['counts']['all_source_rows_accounted']
 plan['alias_event_metadata']=[{k:e[k] for k in ('key','role','context','quarantine','warnings')} for key,e in plan['all_source_events'].items() if key in plan['aliases']]
 plan.pop('all_source_events')
 source_files=('alpine_private_reconstruction_candidate.py','alpine_private_reconstruction.py','alpine_private_reconstruction_kernels.py','alpine_private_reconstruction_features.py')
 plan['source_code_sha256']={n:sha(pathlib.Path(__file__).with_name(n)) for n in source_files}
 # Complete pre-arithmetic bound: every CSV universe including metadata-only
 # query actors, exact variable metadata, compressed index and ENFORCED manifest.
 plan['output_measurements']=output_measurements(plan)
 estimate=plan['output_measurements']['total_max_bytes'];plan['output_upper_bound_bytes']=estimate
 if estimate>OUTPUT_CAP:plan['global_holds'].append('PROVED_OUTPUT_BOUND_EXCEEDS_256MIB');plan['construction_pass']=False
 path=out/'qualified-plan.json.gz'
 class CountedText:
  def __init__(self,handle):self.handle=handle;self.bytes=0
  def write(self,text):
   self.bytes+=len(text.encode('utf-8'));require(self.bytes+decoded_index_bytes<=DECODED_CAP,'COMBINED_UNCOMPRESSED_PLAN_INDEX_CAP');return self.handle.write(text)
 with gzip.open(path,'wt',encoding='utf-8',compresslevel=1) as f:
  counter=CountedText(f);json.dump(plan,counter,sort_keys=True,separators=(',',':'),default=lambda x:sorted(x) if isinstance(x,set) else (_ for _ in ()).throw(TypeError('unsupported plan type')))
 uncompressed_bytes=counter.bytes
 require(path.stat().st_size+index_path.stat().st_size<=60*1024**2,'PLAN_OUTPUT_CAP')
 report={'schema':VERSION,'phase':'preflight','construction_pass':plan['construction_pass'],'counts':plan['counts'],'global_holds':plan['global_holds'],'feature_contract':FEATURES,'cutoff_exclusive':descriptor['cutoff_exclusive'],'qualified_plan':{'file':path.name,'bytes':path.stat().st_size,'sha256':sha(path)},'source_index':plan['source_index_binding'],'uncompressed_plan_bytes':uncompressed_bytes,'uncompressed_index_bytes':decoded_index_bytes,'combined_uncompressed_bytes':uncompressed_bytes+decoded_index_bytes,'output_measurements':plan['output_measurements'],'estimated_construct_output_bytes':estimate,'inputs':descriptor['inputs'],'quarantine_is_methodology_not_repaired_results':True,'official_ratings_unchanged':True,'model_adoption_authorized':False,'numerical_construction_performed':False}
 report_bytes=(json.dumps(report,indent=2)+'\n').encode();require(len(report_bytes)<=4*1024**2 and path.stat().st_size+index_path.stat().st_size+len(report_bytes)<=64*1024**2,'PREFLIGHT_INCLUSIVE_OUTPUT_CAP')
 (out/'PREFLIGHT.json').write_bytes(report_bytes);return report


class CsvSink:
 def __init__(self,root,plan):
  self.root=root;self.plan=plan;self.handles=[];self.writers={};self.latest={};self.stream_rows=0;self.feature_rows=0;self.training_rows=0
  self.events={e['number']:e for e in plan['events']}
  for stream in STREAMS:
   label=stream.replace(' ','_');self.writers[stream]=self.writer('pred_'+label+'.csv',['Ledger','EventNumber','ID','PrivatePre','PrivatePost','Applied'])
  self.features=self.writer('men_event_features.csv',['EventNumber','ID']+FEATURE_COLUMNS)
  self.training=self.writer('men_training_features.csv',['PrimarySourceRecord','EventNumber','ID','EventQuarantined']+FEATURE_COLUMNS)
  self.daily_writer=self.writer('men_daily_states.csv',['Date','PrivateSeason','ID','ExcludedSourceEventsToDate','PrivateReferenceMember']+['ReconstructedEndDate_'+s for s in STREAMS])
 def writer(self,name,header):
  f=BoundedCsvFile((self.root/name).open('x',newline='',encoding='utf-8'),self.plan['output_measurements']['csv_max_bytes'][name]);self.handles.append(f);w=csv.writer(f);w.writerow(header);return w
 def stream(self,name,row):
  kind='reference' if name.startswith('reference_') else 'supplemental';stream=name[len(kind)+1:]
  self.writers[stream].writerow((kind,)+row);self.stream_rows+=1
 def feature(self,number,actor,values):
  self.features.writerow([number,actor]+[values[s] for s in STREAMS]);self.feature_rows+=1
  event=self.events[number]
  if event['role']=='primary':
   # EVERY original primary competitive occurrence gets a feature row. Source
   # labels remain outside this matrix; quarantine forbids silent fit filtering.
   for ob in event['observations'].values():
    if ob['id']!=actor:continue
    for variant in ob['alternatives'].values():
     for loc in variant['locators']:
      self.training.writerow([loc['record'],number,actor,bool(event['quarantine'])]+[values[s] for s in STREAMS]);self.training_rows+=1
 def daily(self,row):
  self.latest[row['id']]=row
  self.daily_writer.writerow([row['date'],row['season'],row['id'],row['quarantined_events_to_date'],row['private_reference_member']]+[row['states'][s] for s in STREAMS])
 def close(self):
  for f in self.handles:f.close()


def construct(plan_item,out,operative):
 require(operative.get('operation')=='PRIVATE_RECONSTRUCTION' and operative.get('execution_authorized') is True,'EXPLICIT_CONSTRUCTION_OPERATIVE_REQUIRED')
 verdict=json.loads(read_bound(operative['E_verdict']))
 require(type(operative.get('E_positive_status')) is str and bool(operative['E_positive_status']) and verdict.get(operative['E_status_key'])==operative['E_positive_status'],'POSITIVE_E_SOURCE_STATUS_REQUIRED')
 reviewed_manifest_raw=read_bound(operative['source_manifest']);reviewed_manifest=json.loads(reviewed_manifest_raw)
 require(verdict.get(operative['E_manifest_key'])==operative['source_manifest']['sha256'],'E_REVIEWED_MANIFEST_BINDING')
 expected_code={}
 for name in ('alpine_private_reconstruction_candidate.py','alpine_private_reconstruction.py','alpine_private_reconstruction_kernels.py','alpine_private_reconstruction_features.py'):
  pin=reviewed_manifest['files']['source/'+name]['sha256'];require(sha(pathlib.Path(__file__).with_name(name))==pin,'ACTUAL_REVIEWED_CODE_BINDING');expected_code[name]=pin
 require(type(plan_item['bytes']) is int and 0<=plan_item['bytes']<=COMPRESSED_CAP,'PLAN_COMPRESSED_CAP')
 raw=read_bound(plan_item);uncompressed=decode_gzip(raw,DECODED_CAP,'PLAN_UNCOMPRESSED_CAP');plan_decoded_bytes=len(uncompressed)
 plan=json.loads(uncompressed);del uncompressed,raw
 require(plan['version']==VERSION and plan['feature_contract']==FEATURES and plan['construction_pass'],'APPROVED_PLAN_REQUIRED')
 require(plan['source_code_sha256']==expected_code,'PREFLIGHT_CONSTRUCTION_SOURCE_BINDING')
 require(operative['qualified_plan_sha256']==plan_item['sha256'],'OPERATIVE_PLAN_BINDING')
 index_binding=plan['source_index_binding']
 require(type(index_binding['bytes']) is int and index_binding['bytes']>=0 and plan_item['bytes']+index_binding['bytes']<=COMPRESSED_CAP,'COMBINED_COMPRESSED_PLAN_INDEX_CAP')
 require(type(index_binding.get('decoded_bytes')) is int and 0<=index_binding['decoded_bytes']<=DECODED_CAP-plan_decoded_bytes,'COMBINED_DECODED_PLAN_INDEX_CAP')
 index_bytes=read_bound(index_binding)
 decoded_index=decode_gzip(index_bytes,index_binding['decoded_bytes'],'INDEX_UNCOMPRESSED_CAP')
 require(len(decoded_index)==index_binding['decoded_bytes'] and len(decoded_index.splitlines())==plan['source_index_rows'],'INDEX_DECODED_BINDING');del decoded_index
 measurements=output_measurements(plan)
 require(measurements==plan['output_measurements'] and measurements['total_max_bytes']==plan['output_upper_bound_bytes']<=OUTPUT_CAP,'COMPLETE_OUTPUT_BOUND')
 metadata=metadata_bytes(plan)
 # Every construction input is now authenticated and bounded. Only now may
 # this one attempt create products or enter rating arithmetic.
 out.mkdir(exist_ok=False);sink=CsvSink(out,plan)
 try:completion=reconstruct(plan,sink)
 finally:sink.close()
 cutoff=plan['cutoff_exclusive'];season=private_season(cutoff)
 with (out/'men_query_features.csv').open('x',newline='') as f:
  bounded=BoundedCsvFile(f,plan['output_measurements']['csv_max_bytes']['men_query_features.csv']);w=csv.writer(bounded);w.writerow(['AsOfExclusive','ID','SourceInitialization']+FEATURE_COLUMNS)
  for actor in plan['pre_cutoff_source_actor_ids']:
   row=sink.latest.get(actor)
   if row is None:w.writerow([cutoff,actor,'source_metadata_only_base1300']+[BASE for s in STREAMS]);continue
   require(row['date']<cutoff,'QUERY_STRICT_PRIOR_DATE');w.writerow([cutoff,actor,'reconstructed_prior_date_state']+[roll(row['states'][s],row['season'],season) for s in STREAMS])
 (out/'source-index.jsonl.gz').write_bytes(index_bytes)
 del index_bytes
 for name,blob in metadata.items():(out/name).write_bytes(blob)
 products={p.name:{'bytes':p.stat().st_size,'sha256':sha(p)} for p in out.iterdir() if p.is_file()}
 require(sum(p['bytes'] for p in products.values())+MANIFEST_CAP<=plan['output_upper_bound_bytes']<=OUTPUT_CAP,'OUTPUT_CAP_NO_RETRY')
 manifest={**completion,'phase':'private_candidate','sex':'M','cutoff_exclusive':cutoff,'products':products,'inputs':plan['input_bindings'],'qualified_plan_sha256':plan_item['sha256'],'counts':plan['counts'],'output_counts':{'stream_rows':sink.stream_rows,'feature_rows':sink.feature_rows,'original_primary_competitive_feature_rows':sink.training_rows,'query_actors':len(plan['pre_cutoff_source_actor_ids'])},'parameters':{'base':1300,'difference':400,'season_discount':.85,'combined':.8,'K':'private-reference-applied-entry-count-ratio-strict-prior-date-cap1to5-cold5'},'not_original_recorded_anchors':True,'source_rank_semantics':'legacy source ordering proxy unless quarantined; not asserted official finish rank','source_labels':'immutable original primary, record ordinal join; quarantine must HOLD full model fit, never silently remove rows','model_fit_admitted':False,'primary_quarantined_training_rows':sum(len(v['locators']) for e in plan['events'] if e['role']=='primary' and e['quarantine'] for ob in e['observations'].values() for v in ob['alternatives'].values()),'query_training_feature_columns':FEATURE_COLUMNS,'production_default':False,'publication':False}
 manifest_bytes=(json.dumps(manifest,indent=2)+'\n').encode();require(len(manifest_bytes)<=MANIFEST_CAP,'FINAL_MANIFEST_CAP')
 require(sum(p['bytes'] for p in products.values())+len(manifest_bytes)<=plan['output_upper_bound_bytes']<=OUTPUT_CAP,'FINAL_INCLUSIVE_OUTPUT_CAP')
 (out/'manifest.json').write_bytes(manifest_bytes);return manifest


def main():
 p=argparse.ArgumentParser();p.add_argument('mode',choices=['preflight','construct']);p.add_argument('--descriptor',required=True,type=pathlib.Path);p.add_argument('--descriptor-sha256',required=True);p.add_argument('--output',required=True,type=pathlib.Path);a=p.parse_args();d=json.loads(descriptor_buffer(a.descriptor,a.descriptor_sha256))
 if a.mode=='preflight':
  require(d.get('mode')=='PRIVATE_RECONSTRUCTION_PREFLIGHT' and d.get('execution_authorized') is True,'EXPLICIT_PREFLIGHT_OPERATIVE_REQUIRED')
 result=preflight(d,a.output) if a.mode=='preflight' else construct(d['qualified_plan'],a.output,d['operative']);print(json.dumps({'phase':result['phase'],'construction_pass':result.get('construction_pass'),'model_adoption':False}))

if __name__=='__main__':
 sys.dont_write_bytecode=True
 try:main()
 except Exception as e:print(json.dumps({'status':'FAILED_STOP_NO_RETRY','error_type':type(e).__name__}));sys.exit(1)
