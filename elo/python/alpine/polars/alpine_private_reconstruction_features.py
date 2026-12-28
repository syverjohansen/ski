"""Explicit PRIVATE paired feature provider; no model, identity or default switch.

Every original primary competitive record is retained by source ordinal. A full
model fit remains HOLD when any event is quarantined; filtering those rows is
not an automatic authority to change the training cohort. This is not a normal
forecast CLI integration or an adoption/quality seal.
"""
import csv,json,pathlib,hashlib,math
from alpine_private_reconstruction import VERSION,FEATURES,STREAMS,FEATURE_COLUMNS,require


def digest(path):
 h=hashlib.sha256()
 with path.open('rb') as f:
  for b in iter(lambda:f.read(1024*1024),b''):h.update(b)
 return h.hexdigest()


def select_private_candidate(manifest,expected_sha256,*,mode,cutoff):
 require(mode=='private-reconstructed-v1','EXPLICIT_PRIVATE_SOURCE_OPTION_REQUIRED')
 p=pathlib.Path(manifest);require(not p.is_symlink() and digest(p)==expected_sha256,'MANIFEST_SHA')
 m=json.loads(p.read_bytes());require(m['version']==VERSION and m['feature_contract']==FEATURES and m['cutoff_exclusive']==cutoff and m['not_original_recorded_anchors'] is True and m['official_ratings_unchanged'] is True and m['production_default'] is False and m['publication'] is False,'PRIVATE_PAIRED_FEATURE_CONTRACT')
 require(m['query_training_feature_columns']==FEATURE_COLUMNS,'FEATURE_COLUMN_CONTRACT')
 paths={}
 for name in ('men_training_features.csv','men_query_features.csv'):
  ref=m['products'][name];path=p.parent/name;require(not path.is_symlink() and path.is_file() and path.stat().st_size==ref['bytes'] and digest(path)==ref['sha256'],'PRODUCT_BINDING');paths[name]=path
 return {'manifest':m,'products':paths,'feature_columns':FEATURE_COLUMNS,'model_fit_status':'HOLD_PENDING_SEPARATE_QUALITY_AND_LABEL_ADMISSION','source_default_changed':False}


def require_full_model_admission(selected):
 # A source candidate is not a model qualification. This gate deliberately has
 # no row-filter escape hatch, even when callers could fit a smaller dataframe.
 require(selected['manifest'].get('model_fit_admitted') is True and selected['manifest'].get('primary_quarantined_training_rows',0)==0,'FULL_MODEL_ADMISSION_HOLD_NO_COHORT_FILTER')


def query_rows(selected,requested_canonical_ids):
 with selected['products']['men_query_features.csv'].open(newline='') as f:
  rows=list(csv.DictReader(f))
 index={r['ID']:r for r in rows};require(len(index)==len(rows),'QUERY_ID_UNIQUENESS')
 require(len(requested_canonical_ids)==len(set(requested_canonical_ids)),'REQUESTED_ID_UNIQUENESS')
 require(set(requested_canonical_ids)<=set(index),'UNKNOWN_CANONICAL_ID_HOLD_NO_DEFAULT_OR_DROP')
 result=[]
 for cid in requested_canonical_ids:
  row=index[cid];require(row['AsOfExclusive']==selected['manifest']['cutoff_exclusive'],'QUERY_CUTOFF')
  values={s:float(row[s]) for s in FEATURE_COLUMNS};require(all(math.isfinite(v) for v in values.values()),'FINITE_QUERY_FEATURES_REQUIRED')
  result.append({'ID':cid,**values})
 return result


def training_rows(selected,expected_primary_record_ids):
 """Pair every external original label record by ordinal, never an inner join."""
 with selected['products']['men_training_features.csv'].open(newline='') as f:rows=list(csv.DictReader(f))
 index={int(r['PrimarySourceRecord']):r for r in rows};require(len(index)==len(rows),'TRAIN_RECORD_UNIQUENESS')
 require(set(index)==set(expected_primary_record_ids),'FULL_PRIMARY_TRAIN_COHORT_REQUIRED')
 result=[]
 for ordinal,cid in expected_primary_record_ids.items():
  row=index[ordinal];require(row['ID']==cid,'PRIMARY_TRAIN_IDENTITY')
  values={s:float(row[s]) for s in FEATURE_COLUMNS};require(all(math.isfinite(v) for v in values.values()),'FINITE_TRAIN_FEATURES_REQUIRED')
  result.append({'PrimarySourceRecord':ordinal,'ID':cid,'EventQuarantined':row['EventQuarantined'],**values})
 return result
