"""Pure, opt-in shadow calculator; no I/O, rating updates or default policy switch."""
from dataclasses import dataclass
from datetime import date
import re
from types import MappingProxyType

STREAMS=('Overall','Sprint','Distance','Sprint_C','Sprint_F','Distance_C','Distance_F','Classic','Freestyle')
STREAM_TO_ELO={'Overall':'Elo',**{s:s+'_Elo' for s in STREAMS if s!='Overall'}}
SELECTORS=('legacy_filtered_elo_v1','accepted_incremental_v1')

def _integer(x,positive=False):
 if type(x) is not int or x<(1 if positive else 0):raise ValueError('typed nonnegative/positive integer')
 return x

def _day(x):
 if type(x) is not str or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',x):raise ValueError('canonical ISO day')
 return date.fromisoformat(x)

def legacy_entry_k(entries,reference):
 """Exact original entry-normalized arithmetic, with explicit input guards."""
 return max(1.,min(5.,float(_integer(reference,True)/_integer(entries,True))))

@dataclass(frozen=True)
class SeasonCounts:
 sex:str
 season:int
 last_result_day:str
 entries:dict
 contexts:dict
 selector_id:str
 source_sha256:str
 def __post_init__(self):
  if self.sex not in ('L','M') or self.selector_id not in SELECTORS:raise ValueError('explicit sex/selector')
  _integer(self.season,True);_day(self.last_result_day)
  if type(self.source_sha256)is not str or re.fullmatch('[0-9a-f]{64}',self.source_sha256) is None:raise ValueError('count-source authority SHA256')
  for obj in (self.entries,self.contexts):
   if set(obj)!=set(STREAMS):raise ValueError('exact all9 count keys')
   for v in obj.values():_integer(v)
  if self.entries['Overall']<=0 or self.contexts['Overall']<=0:raise ValueError('no fabricated empty Overall season')
  for s in STREAMS:
   if self.contexts[s]>self.contexts['Overall'] or self.entries[s]>self.entries['Overall'] or self.entries[s]<self.contexts[s] or (self.entries[s]==0)!=(self.contexts[s]==0):raise ValueError('subset/entry/context count contract')
  object.__setattr__(self,'entries',MappingProxyType(dict(self.entries)))
  object.__setattr__(self,'contexts',MappingProxyType(dict(self.contexts)))


def counts_from_admitted(records,*,sex,season,selector_id,source_sha256):
 """Count explicit source-admitted full contexts, not entry rows or inferred formats.
 Every record: context_key, sex, season, day, entries, streams. No selectors run
 here; their exact upstream identity is carried by selector_id/source SHA.
 """
 _integer(season,True)
 entries=dict.fromkeys(STREAMS,0);contexts=dict.fromkeys(STREAMS,0);seen=set();days=[]
 for r in records:
  if set(r)!={'context_key','sex','season','day','entries','streams'} or r['sex']!=sex or r['season']!=season:raise ValueError('one explicit sex/season and exact record schema')
  _integer(r['season'],True)
  k=r['context_key']
  if type(k)is not str or not re.fullmatch('[0-9a-f]{64}',k) or k in seen:raise ValueError('unique authenticated context key')
  seen.add(k);_day(r['day']);days.append(r['day']);n=_integer(r['entries'],True)
  ss=r['streams']
  if not isinstance(ss,(tuple,list)) or len(ss)!=len(set(ss)) or 'Overall' not in ss or set(ss)-set(STREAMS):raise ValueError('exact admitted source memberships')
  for s in ss:entries[s]+=n;contexts[s]+=1
 if not days:raise ValueError('empty census is missing authority, not a completed season')
 return SeasonCounts(sex,season,max(days),entries,contexts,selector_id,source_sha256)


def _book(counts,sex,selector_id):
 if sex not in ('L','M') or selector_id not in SELECTORS:raise ValueError('explicit sex/selector')
 seen=set();out=[]
 for c in counts:
  if not isinstance(c,SeasonCounts):raise ValueError('typed seasonal count ledger')
  key=(c.sex,c.season)
  if key in seen:raise ValueError('duplicate seasonal count record')
  seen.add(key)
  if c.sex==sex:
   if c.selector_id!=selector_id:raise ValueError('caller/count selector mismatch')
   out.append(c)
 return sorted(out,key=lambda c:c.season)


def _receipt(anchor,reference,stream,mode,used):
 base=legacy_entry_k(anchor.entries['Overall'],reference)
 n=anchor.contexts[stream];supported=n>0
 raw=base*(anchor.contexts['Overall']/n)**.5 if supported else base
 return dict(K=max(1.,min(5.,raw)),raw=raw,Overall_base=base,anchor_season=anchor.season,
  anchor_last_result_day=anchor.last_result_day,stream=stream,mode=mode,frequency_supported=supported,
  reason='sqrt_admitted_context_frequency' if supported else 'no_anchor_discipline_contexts_unadjusted_Overall_base',
  Overall_contexts=anchor.contexts['Overall'],discipline_contexts=n,upper_clipped=raw>5,
  count_sources=[dict(season=c.season,sha256=c.source_sha256) for c in used],selector_id=anchor.selector_id,
  interpretation='shadow-only formula candidate; cap5 provisional, not an identified global ceiling')


def historical_k(counts,*,sex,season,stream,selector_id):
 """Completed-season descriptive vintage; full supplied reference explicit."""
 _integer(season,True)
 if stream not in STREAMS:raise ValueError('canonical stream')
 book=_book(counts,sex,selector_id);matches=[c for c in book if c.season==season]
 if len(matches)!=1:raise ValueError('historical target-season count authority missing')
 r=_receipt(matches[0],max(c.entries['Overall'] for c in book),stream,'completed_season_historical',book)
 r['descriptive_future_reference_counts']=True
 return r


def predictive_k(counts,*,sex,season,day,stream,selector_id):
 """Previous completed season only; current/same-day additions cannot change K."""
 _integer(season,True);d=_day(day)
 if stream not in STREAMS:raise ValueError('canonical stream')
 past=[c for c in _book(counts,sex,selector_id) if c.season<season]
 if any(_day(c.last_result_day)>=d for c in past):raise ValueError('prior-season ledger reaches query day/future')
 if not past:return dict(K=1.,raw=1.,Overall_base=None,anchor_season=None,anchor_last_result_day=None,stream=stream,mode='prior_completed_season_predictive',frequency_supported=False,reason='no_prior_completed_season_K1',selector_id=selector_id,count_sources=[],Overall_contexts=None,discipline_contexts=None,upper_clipped=False,interpretation='unsupported declared K1 initialization, not inferred count authority')
 return _receipt(past[-1],max(c.entries['Overall'] for c in past),stream,'prior_completed_season_predictive',past)
