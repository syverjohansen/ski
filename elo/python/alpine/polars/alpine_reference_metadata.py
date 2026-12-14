"""Closed selected historical-reference metadata; no provider or raw B reads."""
import csv,hashlib,io,json,re
from datetime import date
from pathlib import Path
from alpine_results_elo_replay import historical_newcomer_seed,STREAMS,BASE_ELO
from alpine_two_run_incremental import IncrementalError
SCHEMA='nordicnumbers.alpine-reference-metadata/v1'
POLICY='original_replay_sex_known_historical_reference/v1'
FIELDS=('Date','ID','Skier','Nation','Birthday','Sex','Season','Race','Distance','City','Place','source_record_ordinal','source_byte_offset','source_raw_row_sha256')
DESCRIPTOR_FIELDS={'sex','canonical_athlete_id','fis_competitor_id','fis_code','first_event_date','first_event_id','canonical_name','canonical_nation','birthday_sha256','seed_record_ordinal','seed_raw_row_sha256','reference_rows'}
def need(x,msg):
 if not x:raise IncrementalError(msg)
def sha(raw):return hashlib.sha256(raw).hexdigest()
def hexsha(x):return isinstance(x,str) and re.fullmatch('[0-9a-f]{64}',x) is not None
def load_reference_bundle(path,expected_sha256):
 raw=path.read_bytes();need(hexsha(expected_sha256) and sha(raw)==expected_sha256,'reference manifest hash differs');m=json.loads(raw)
 need(m.get('schema')==SCHEMA and m.get('policy')==POLICY,'reference schema/policy differs')
 name=m.get('metadata_file');need(isinstance(name,str) and Path(name).name==name and name.endswith('.csv'),'reference metadata path escapes')
 p=path.parent/name;need(not p.is_symlink(),'reference metadata symlink');data=p.read_bytes();need(len(data)==m.get('metadata_bytes') and sha(data)==m.get('metadata_sha256'),'reference metadata bytes/hash differ')
 source=m.get('source',{});need(source.get('EOF') is True and hexsha(source.get('sha256')) and hexsha(source.get('eof_receipt_sha256')) and type(source.get('bytes')) is int and source['bytes']>0 and isinstance(source.get('blob'),str) and re.fullmatch('[a-f0-9]{40}',source['blob']),'reference EOF/source authority missing')
 reader=csv.DictReader(io.StringIO(data.decode('utf-8-sig')));need(tuple(reader.fieldnames or ())==FIELDS,'reference metadata schema differs')
 rows={};ordinals=set()
 for row in reader:
  need(None not in row and row['Sex'] in {'M','L'} and row['ID'],'invalid reference row/sex/key');key=(row['Sex'],row['ID']);ordinal=int(row['source_record_ordinal']);need(ordinal>=2 and ordinal not in ordinals and int(row['source_byte_offset'])>=0 and hexsha(row['source_raw_row_sha256']),'reference row locator duplicate/malformed');ordinals.add(ordinal)
  need(date.fromisoformat(row['Date'][:10]).isoformat()==row['Date'][:10] and row['Date']==row['Date'][:10],'reference date precision');rows.setdefault(key,[]).append(row)
 actors=m.get('actors');need(isinstance(actors,list),'missing reference actor selection');expected={}
 for a in actors:
  key=(a.get('sex'),a.get('canonical_athlete_id'));need(key[0] in {'M','L'} and key[1] and key not in expected and type(a.get('rows')) is int and a['rows']>0,'duplicate/malformed reference actor selection');expected[key]=a['rows']
 need(expected=={k:len(v) for k,v in rows.items()},'reference actor membership/count differs')
 return dict(manifest_sha256=sha(raw),metadata_sha256=sha(data),source=source,rows=rows)
def validate_reference_descriptors(bundle,descriptors):
 need(isinstance(descriptors,list),'missing initializer allowlist');out={}
 for d in descriptors:
  need(set(d)==DESCRIPTOR_FIELDS,'initializer descriptor keys differ');key=(d['sex'],d['canonical_athlete_id']);need(key not in out and key in bundle['rows'],'initializer actor missing/duplicate/unselected')
  need(type(d['seed_record_ordinal']) is int and d['seed_record_ordinal']>=2 and type(d['reference_rows']) is int and d['reference_rows']>0 and hexsha(d['birthday_sha256']) and hexsha(d['seed_raw_row_sha256']),'initializer descriptor provenance types differ')
  need(d['sex'] in {'M','L'} and all(isinstance(d[k],str) and d[k] for k in ['canonical_athlete_id','fis_competitor_id','fis_code','canonical_name','canonical_nation','first_event_id']),'initializer typed identity incomplete')
  need(d['fis_competitor_id'].isdigit() and d['fis_code'].isdigit() and d['first_event_id'].startswith('FIS:AL:'),'initializer provider namespace differs')
  date.fromisoformat(d['first_event_date']);candidate=dict(canonical_athlete_id=d['canonical_athlete_id'],canonical_name=d['canonical_name'],canonical_nation=d['canonical_nation'],date=d['first_event_date'])
  seed=historical_newcomer_seed(bundle['rows'][key],sex=d['sex'],candidate=candidate)
  need(len(bundle['rows'][key])==d['reference_rows'] and int(seed['source_record_ordinal'])==d['seed_record_ordinal'] and seed['source_raw_row_sha256']==d['seed_raw_row_sha256'] and sha(seed['Birthday'].encode())==d['birthday_sha256'],'initializer seed/cutoff/source hash differs');out[key]=(d,seed)
 need(set(out)==set(bundle['rows']),'initializer allowlist differs from complete reference actor selection')
 return out
def reference_starting_state(bundle,descriptor,seed,season):
 """Called ONLY in reviewed numerical mode, after exact reference/actor gates."""
 return dict(ratings={s:BASE_ELO for s in STREAMS},experience=0,last_event=dict(date=seed['Date'],season=int(seed['Season']),race=int(seed['Race'])),prepared_for_season=season,prior_provenance=dict(source_kind='original_historical_reference_initializer',reference_source_sha256=bundle['source']['sha256'],reference_manifest_sha256=bundle['manifest_sha256'],reference_metadata_sha256=bundle['metadata_sha256'],source_record_ordinal=int(seed['source_record_ordinal']),source_row_sha256=seed['source_raw_row_sha256'],initializer_policy=POLICY,canonical_athlete_id=descriptor['canonical_athlete_id'],sex=descriptor['sex'],fis_competitor_id=descriptor['fis_competitor_id'],fis_code=descriptor['fis_code'],operation='original_reference_Exp0_BASE1300_no_B_rating'))
