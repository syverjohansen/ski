"""Only tiny fictional state transitions; no actual history, network or models."""
import copy,csv,json,tempfile,unittest
from collections import Counter
from pathlib import Path
from unittest.mock import patch

import alpine_persisted_repair as engine
import alpine_declared_cohort as cohort
from alpine_repair_common import object_hash,digest,jsonl_bytes,RepairError,canonical_bytes
from alpine_results_elo_replay import STREAMS,PREVIOUS_COLUMNS
from test_alpine_persisted_repair import synthetic_inputs,dump,pin


def synthetic_cohort(root, season=2025):
    plan,path,out=synthetic_inputs(root)
    offset=2027-season
    def years(text):
        return text.replace('2026',str(2026-offset)).replace('2027',str(2027-offset))
    # Retag only explicitly fictional fixture inputs, never an actual athlete/history.
    for ref in plan['histories'].values():
        p=Path(ref['path']);p.write_text(years(p.read_text()),newline='');ref['sha256']=digest(p.read_bytes())
    for spec in plan['events']:
        spec['event']['date']=years(spec['event']['date']);spec['event']['season']=season
        body=Path(spec['official_body']['path']);body.write_bytes(years(body.read_bytes().decode()).encode());spec['official_body']['sha256']=digest(body.read_bytes())
        p=Path(spec['candidate']['path']);value=json.loads(p.read_text());value['event']=copy.deepcopy(spec['event']);value['source_sha256']=spec['official_body']['sha256'];spec['candidate']=dump(p,value)
    # Existing independent identity importer; no novel mappings or initialization.
    base=[]
    for sex in ('M','L'):
        for n in (1,2,3,4):base.append(dict(sex=sex,source_namespace='FIS:AL',fis_competitor_id=str(900+n),fis_code=str(8000+n),canonical_athlete_id=str(n),authority='pinned_previously_reviewed_candidate_base'))
    identity,identity_sha=engine.import_reviewed_bindings(plan['identity'],path.parent,base)
    keys=sorted((r['sex'],r['canonical_athlete_id']) for r in identity)
    proofs=[];counts={}
    # Independent simple-fixture CSV oracle (fixture has no embedded newlines).
    for sex,ref in plan['histories'].items():
        raw=Path(ref['path']).read_bytes();lines=raw.splitlines(keepends=True)
        rows=list(csv.DictReader(raw.decode().splitlines()))
        prefix=[(line,row) for line,row in enumerate(rows,2) if int(row['Season'])<season]
        counter=Counter((int(row['Season']),row['Distance'],row['Event']) for _,row in prefix)
        Kdoc={'schema_version':'nordicnumbers.alpine-K-count-cohort/v1','sex':sex,
              'basis':'externally_reviewed_complete_stream_counts','source_evidence':[ref],
              'counts':[dict(season=k[0],distance=k[1],event=k[2],count=n) for k,n in sorted(counter.items())]}
        counts[sex]=dump(path.parent/(sex+'-K-counts.json'),Kdoc)
        for _,cid in (k for k in keys if k[0]==sex):
            records=[(line,row) for line,row in prefix if row['ID']==cid]
            line,row=max(records,key=lambda item:(item[1]['Date'],int(item[1]['Season']),int(item[1]['Race'])))
            pointers={}
            for stream in STREAMS:
                eligible=[(n,r) for n,r in records if r['Event']!='Offseason' and engine.stream_includes(stream,r['Distance'])]
                pointers[stream]=max(eligible,key=lambda item:(item[1]['Date'],int(item[1]['Season']),int(item[1]['Race'])))[0] if eligible else None
            proofs.append(dict(sex=sex,canonical_athlete_id=cid,history_sha256=ref['sha256'],csv_line=line,
                               raw_record_sha256=digest(lines[line-1]),full_row_sha256=object_hash(row),
                               transform='stored_Pelo*.85+1300*.15_once' if row['Event']=='Offseason' and int(row['Season'])==season-1 else 'stored_Elo_no_additional_discount',
                               last_stream_update_keys=pointers))
    plan.update(schema_version=cohort.PLAN_SCHEMA,season=season,K_count_cohort=counts)
    labels={engine.event_metadata(engine.MissingRace(**s['event']),season=season)['event_id']:'World Cup' for s in plan['events']}
    authority={k:copy.deepcopy(plan[k]) for k in ('season','rating_policy','generation_provenance','histories','events','identity','state_admissions','state_admission_authority','expected','predecessor_bundle_sha256','K_count_cohort')}
    authority.update(schema_version=cohort.AUTHORITY_SCHEMA,issuer='root',phase='declared_season_cohort',
                     K_boundary='complete_declared_season_suffix',execution_authorized=False,
                     identity_map_sha256=identity_sha,eligible_keys=[dict(sex=s,canonical_athlete_id=c) for s,c in keys],
                     checkpoint_sources=sorted(proofs,key=lambda r:(r['sex'],r['canonical_athlete_id'])),event_labels=labels)
    plan['cohort_authority']=dump(path.parent/'cohort-authority.json',authority)
    plan['source_code_sha256']=engine.source_code_sha256();dump(path,plan)
    return plan,path,out,authority


class DeclaredCohortTests(unittest.TestCase):
    def test_historical_season_formula_all_cells_and_once_rollover(self):
        with tempfile.TemporaryDirectory() as d:
            plan,path,_,authority=synthetic_cohort(Path(d))
            engine.read_plan(path,pin(path)['sha256'])
            prepared=engine.prepare_inputs(plan,path.parent)
            self.assertEqual(len(prepared['states']),8)
            one=prepared['states'][('L','1')]
            with open(plan['histories']['L']['path'],newline='') as f:rows=list(csv.DictReader(f))
            offseason=next(r for r in rows if r['ID']=='1' and r['Event']=='Offseason')
            for stream in STREAMS:self.assertEqual(one['ratings'][stream],float(offseason[PREVIOUS_COLUMNS[stream]])*.85+1300*.15)
            self.assertEqual(one['checkpoint_id'],object_hash(dict(sex='L',source_history_sha256=plan['histories']['L']['sha256'],cutoff='Season<2025')))
            result=engine.calculate_candidate(plan,prepared)
            self.assertEqual(len(result['rating_transitions']),8)
            self.assertEqual(len(result['classified_performance']),6)
            # Independent tiny pairwise oracle, using original active-stream formula.
            self.assertEqual(result['K_receipt']['by_sex']['L']['factors']['Elo'],3.0)
            for sex in ('M','L'):
                transitions=[t for t in result['rating_transitions'] if t['sex']==sex]
                order={r['canonical_athlete_id']:r['elo_order'] for r in prepared['observations'] if r['sex']==sex and r['elo_eligible']}
                for t in transitions:
                    cid=t['canonical_athlete_id'];pre=t['pre_ratings']['Elo']
                    expected=sum(1/(1+10**((other['pre_ratings']['Elo']-pre)/400)) for other in transitions if other is not t)
                    actual=sum(1 if order[other['canonical_athlete_id']]>order[cid] else .5 if order[other['canonical_athlete_id']]==order[cid] else 0 for other in transitions if other is not t)
                    self.assertAlmostEqual(t['post_ratings']['Elo'],pre+3*(actual-expected),places=11)

            for transition in result['rating_transitions']:
                self.assertEqual(transition['season'],2025)
                self.assertEqual(transition['post_experience'],transition['pre_experience']+1)
                for stream in STREAMS:
                    if stream not in transition['active_streams']:self.assertEqual(transition['pre_ratings'][stream],transition['post_ratings'][stream])
            self.assertTrue(all(r['official_place'] is not None for r in result['classified_performance']))

    def test_missing_wrong_retaged_scope_evidence_blocks_before_transform(self):
        with tempfile.TemporaryDirectory() as d:
            plan,path,_,authority=synthetic_cohort(Path(d))
            changes=[('season',2027),('K_boundary','incremental_batch'),('identity_map_sha256','f'*64),
                     ('eligible_keys',authority['eligible_keys'][:-1]),('checkpoint_sources',authority['checkpoint_sources'][:-1]),
                     ('predecessor_bundle_sha256','b'*64),('execution_authorized',True)]
            for field,value in changes:
                bad=copy.deepcopy(authority);bad[field]=value;p=copy.deepcopy(plan);p['cohort_authority']=dump(path.parent/'changed.json',bad)
                with self.subTest(field=field),patch.object(engine,'checkpoint',side_effect=AssertionError('transform before metadata proof')),self.assertRaises(RepairError):engine.prepare_inputs(p,path.parent)
            for variant in cohort.OLD_VARIANTS:
                bad=copy.deepcopy(plan);bad[variant]={'policy':'old273'}
                with self.subTest(variant=variant),self.assertRaises(RepairError):engine.prepare_inputs(bad,path.parent)
            missing=copy.deepcopy(plan);missing.pop('cohort_authority')
            with self.assertRaises(KeyError):engine.prepare_inputs(missing,path.parent)

    def test_saved_bundle_uses_external_authority_and_raw_proof(self):
        with tempfile.TemporaryDirectory() as d:
            plan,path,out,authority=synthetic_cohort(Path(d))
            release=dump(path.parent/'release.json',dict(phase='isolated_rating_candidate',plan_sha256=pin(path)['sha256'],source_code_sha256=plan['source_code_sha256'],execution_released=True))
            response=engine.write_candidate(path,pin(path)['sha256'],out,release_receipt=Path(release['path']),expected_release_sha256=release['sha256'])
            root=Path(response['bundle']);m=engine.validate_bundle(root,response['manifest_sha256'],cohort_inputs=plan['cohort_authority'])
            self.assertEqual(m['schema_version'],cohort.BUNDLE_SCHEMA);self.assertEqual(m['cohort_season'],2025)
            with self.assertRaises(RepairError):engine.validate_bundle(root,response['manifest_sha256'])
            bad=copy.deepcopy(plan['cohort_authority']);bad['sha256']='f'*64
            with self.assertRaises(RepairError):engine.validate_bundle(root,response['manifest_sha256'],cohort_inputs=bad)
            # Rehash the member and top-level manifest: independent raw proof must still reject.
            original=(root/'manifest.json').read_bytes()
            ref=m['files']['checkpoint'];file=root/ref['path'];raw=file.read_bytes()
            records=[json.loads(line) for line in raw.splitlines()]
            records[0]['ratings']['Elo']+=10
            records[0]=engine.stamped({k:v for k,v in records[0].items() if k!='state_sha256'},'state_sha256')
            data=jsonl_bytes(records);file.write_bytes(data)
            changed=copy.deepcopy(m);changed['files']['checkpoint']['sha256']=digest(data);changed['checkpoint_sha256']=digest(data)
            manifest=canonical_bytes(changed)+b'\n';(root/'manifest.json').write_bytes(manifest)
            with self.assertRaisesRegex(RepairError,'saved checkpoint differs'):
                engine.validate_bundle(root,digest(manifest),cohort_inputs=plan['cohort_authority'])
            file.write_bytes(raw);(root/'manifest.json').write_bytes(original)
            self.assertEqual(engine.validate_bundle(root,response['manifest_sha256'],cohort_inputs=plan['cohort_authority'])['cohort_season'],2025)



    def test_declared_season_boundaries_and_explicit_K_evidence(self):
        with tempfile.TemporaryDirectory() as d:
            plan,path,_,authority=synthetic_cohort(Path(d),season=2026)
            prepared=engine.prepare_inputs(plan,path.parent)
            self.assertTrue(all(s['last_event']['season']<2026 for s in prepared['states'].values()))
            result=engine.calculate_candidate(plan,prepared)
            self.assertTrue(all(t['season']==2026 for t in result['rating_transitions']))
            self.assertEqual(result['K_receipt']['by_sex']['L']['count_cohort_sha256'],plan['K_count_cohort']['L']['sha256'])
            bad=copy.deepcopy(plan);bad['K_count_cohort']=dict(bad['K_count_cohort']);bad['K_count_cohort']['L']=dict(bad['K_count_cohort']['L'],sha256='f'*64)
            with patch.object(engine,'checkpoint',side_effect=AssertionError('transform before K metadata')),self.assertRaises(RepairError):engine.prepare_inputs(bad,path.parent)
            # Even reissued synthetic authority cannot make a bool count valid.
            doc=json.loads(Path(plan['K_count_cohort']['L']['path']).read_text());doc['counts'][0]['count']=True
            newref=dump(path.parent/'invalid-K.json',doc);bad=copy.deepcopy(plan);bad['K_count_cohort']['L']=newref
            auth=copy.deepcopy(authority);auth['K_count_cohort']['L']=newref;bad['cohort_authority']=dump(path.parent/'invalid-K-authority.json',auth)
            with patch.object(engine,'checkpoint',side_effect=AssertionError('transform before K metadata')),self.assertRaises(RepairError):engine.prepare_inputs(bad,path.parent)

    def test_later_event_consumes_changed_previous_poststate(self):
        # The same reviewed calculation loop handles the next event; no parallel Elo implementation.
        with tempfile.TemporaryDirectory() as d:
            plan,path,_,_=synthetic_cohort(Path(d));prepared=engine.prepare_inputs(plan,path.parent)
            earlier=engine.calculate_candidate(plan,prepared)
            later=copy.deepcopy(prepared);event=copy.deepcopy(later['registry'][0]);event.update(event_id='FIS:AL:race:999:final:L',source_event_id='999',date='2024-11-23',race=2)
            members=[r for r in later['observations'] if r['sex']=='L'];later['registry']=[event]
            for row in members:
                for k in engine.EVENT_FIELDS:row[k]=event[k]
            # Use actual prior generated states, and retain legacy official labels for the new synthetic event.
            later['states']={(r['sex'],r['canonical_athlete_id']):r for r in earlier['latest_rating_state']}
            later['observations']=members;later['legacy']={(event['event_id'],s,c):v for (old,s,c),v in prepared['legacy'].items() if s=='L'}
            plan=copy.deepcopy(plan);plan['expected']=dict(events=1,observations=4,rating_eligible=4,classified_performance=3)
            # Metadata validation remains mandatory for real plans; test the existing numerical loop after that seam.
            with patch.object(cohort,'load',return_value=(later['declared_cohort'],b'')),patch.object(cohort,'validate_sources'),patch.object(cohort,'checked_admissions',return_value=[]),patch.object(cohort,'count_history',return_value=later['declared_K_history']):
                result=engine.calculate_candidate(plan,later)
            for row in result['rating_transitions']:
                prior=later['states'][(row['sex'],row['canonical_athlete_id'])]
                self.assertEqual(row['pre_ratings'],prior['ratings'])
                self.assertEqual(row['pre_experience'],prior['experience'])
            # Compare a changed prior: the later result must propagate the upstream change.
            changed=copy.deepcopy(later);changed['states'][('L','1')]['ratings']['Elo']+=40
            changed['states'][('L','1')]=engine.stamped({k:v for k,v in changed['states'][('L','1')].items() if k!='state_sha256'},'state_sha256')
            with patch.object(cohort,'load',return_value=(changed['declared_cohort'],b'')),patch.object(cohort,'validate_sources'),patch.object(cohort,'checked_admissions',return_value=[]),patch.object(cohort,'count_history',return_value=changed['declared_K_history']):
                propagated=engine.calculate_candidate(plan,changed)
            self.assertNotEqual(result['rating_transitions'][1]['post_ratings']['Elo'],propagated['rating_transitions'][1]['post_ratings']['Elo'])
