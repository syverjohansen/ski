"""Fictional saved-bundle regressions adapted from the independent review probes."""
import copy,csv,io,json,tempfile,unittest
from pathlib import Path
import alpine_persisted_repair as e
from alpine_repair_common import digest,canonical_bytes,object_hash,jsonl_bytes,RepairError
from test_alpine_declared_cohort import synthetic_cohort
from test_alpine_persisted_repair import dump,pin

def write(plan,path,out):
    dump(path,plan)
    release=dump(path.parent/'release.json',dict(phase='isolated_rating_candidate',plan_sha256=pin(path)['sha256'],source_code_sha256=plan['source_code_sha256'],execution_released=True))
    response=e.write_candidate(path,pin(path)['sha256'],out,release_receipt=Path(release['path']),expected_release_sha256=release['sha256'])
    return Path(response['bundle']),response['manifest_sha256']

def reseal(root,m):
    for role,ref in m['files'].items():
        if role=='attempt':continue
        b=(root/ref['path']).read_bytes();ref['sha256']=digest(b)
        if 'bytes' in ref:ref['bytes']=len(b)
    a=root/m['files']['attempt']['path'];attempt=json.loads(a.read_bytes())
    attempt['outputs_sha256']={k:r['sha256'] for k,r in m['files'].items() if k!='attempt'}
    b=canonical_bytes(attempt)+b'\n';a.write_bytes(b);m['files']['attempt']['sha256']=digest(b)
    if 'bytes' in m['files']['attempt']:m['files']['attempt']['bytes']=len(b)
    b=canonical_bytes(m)+b'\n';(root/'manifest.json').write_bytes(b);return digest(b)

def rebind_history(plan,auth,sex):
    ref=plan['histories'][sex];ref.update(pin(Path(ref['path'])));auth['histories'][sex]=copy.deepcopy(ref)
    raw=Path(ref['path']).read_bytes();lines=raw.splitlines(keepends=True);rows=list(csv.DictReader(io.StringIO(raw.decode())))
    for proof in auth['checkpoint_sources']:
        if proof['sex']==sex:
            proof['history_sha256']=ref['sha256']
            line,row=max(((n,r) for n,r in enumerate(rows,2) if int(r['Season'])<plan['season'] and r['ID']==proof['canonical_athlete_id']),key=lambda x:(x[1]['Date'],int(x[1]['Season']),int(x[1]['Race'])))
            proof.update(csv_line=line,raw_record_sha256=digest(lines[line-1]),full_row_sha256=object_hash(row))
            for stream in e.STREAMS:
                eligible=[(n,r) for n,r in enumerate(rows,2) if int(r['Season'])<plan['season'] and r['ID']==proof['canonical_athlete_id'] and r['Event']!='Offseason' and e.stream_includes(stream,r['Distance'])]
                proof['last_stream_update_keys'][stream]=max(eligible,key=lambda x:(x[1]['Date'],int(x[1]['Season']),int(x[1]['Race'])))[0] if eligible else None
    kfile=Path(plan['K_count_cohort'][sex]['path']);kd=json.loads(kfile.read_bytes());kd['source_evidence']=[copy.deepcopy(ref)]
    plan['K_count_cohort'][sex]=dump(kfile,kd);auth['K_count_cohort'][sex]=copy.deepcopy(plan['K_count_cohort'][sex])

class SavedSourceTests(unittest.TestCase):
    def test_declared_non_world_cup_writer_and_changed_label_guard(self):
        with tempfile.TemporaryDirectory() as td:
            plan,path,out,auth=synthetic_cohort(Path(td))
            for sex,ref in plan['histories'].items():
                file=Path(ref['path']);rows=list(csv.DictReader(io.StringIO(file.read_text())))
                for row in rows:
                    if int(row['Season'])==2025:row['Event']='World Championships'
                buf=io.StringIO(newline='');w=csv.DictWriter(buf,fieldnames=rows[0].keys(),lineterminator='\r\n');w.writeheader();w.writerows(rows);file.write_bytes(buf.getvalue().encode());ref.update(pin(file))
                rebind_history(plan,auth,sex)
            auth['event_labels']={k:'World Championships' for k in auth['event_labels']}
            plan['cohort_authority']=dump(path.parent/'cohort-authority.json',auth)
            # Preparation and calculation accept the declared labels; actual writer rejects them.
            e.calculate_candidate(plan,e.prepare_inputs(plan,path.parent))
            root,sha=write(plan,path,out)
            e.validate_bundle(root,sha,cohort_inputs=plan['cohort_authority'])
            m=json.loads((root/'manifest.json').read_bytes())
            file=root/m['files']['classified_performance']['path']
            records=[json.loads(x) for x in file.read_bytes().splitlines()]
            records[0]['legacy_row']['Event']='World Cup';file.write_bytes(jsonl_bytes(records))
            changed=reseal(root,m)
            with self.assertRaisesRegex(RepairError,'saved native classified row'):
                e.validate_bundle(root,changed,cohort_inputs=plan['cohort_authority'])

    def test_rehashed_prefix_rejects_original_external_authority(self):
        with tempfile.TemporaryDirectory() as td:
            plan,path,out,_=synthetic_cohort(Path(td));root,sha=write(plan,path,out);m=json.loads((root/'manifest.json').read_bytes())
            ref=m['files']['men_classified_history'];file=root/ref['path'];raw=file.read_bytes()
            # Change historical name only, preserving all source checkpoint states and genuine external pin.
            changed=raw.replace(b'Synthetic Athlete 1',b'FORGED Historical Name',1);self.assertNotEqual(raw,changed);file.write_bytes(changed)
            h=e.history_input(pin(file),root,'M',season=2025,retain_prefix=False)
            m['prefix_bytes_sha256']['M']=h['prefix_sha256'];newsha=reseal(root,m)
            with self.assertRaisesRegex(RepairError,'externally pinned original history'):
                e.validate_bundle(root,newsha,cohort_inputs=plan['cohort_authority'])

    def test_rehashed_native_points_birthday_reject_external_source(self):
        with tempfile.TemporaryDirectory() as td:
            plan,path,out,_=synthetic_cohort(Path(td));root,sha=write(plan,path,out);m=json.loads((root/'manifest.json').read_bytes())
            pfile=root/m['files']['classified_performance']['path'];rows=[json.loads(x) for x in pfile.read_bytes().splitlines()]
            target=next(r for r in rows if r['sex']=='M');cid=target['canonical_athlete_id'];race=target['race']
            target['legacy_row']['Points']='987654';target['legacy_row']['Birthday']='1900-01-01';pfile.write_bytes(jsonl_bytes(rows))
            csvfile=root/m['files']['men_classified_history']['path'];text=csvfile.read_text();cr=list(csv.DictReader(io.StringIO(text)))
            for row in cr:
                if row['Season']=='2025' and row['ID']==cid and int(row['Race'])==race:row.update(Points='987654',Birthday='1900-01-01')
            buf=io.StringIO(newline='');w=csv.DictWriter(buf,fieldnames=cr[0].keys(),lineterminator='\n');w.writeheader();w.writerows(cr)
            # Preserve original prefix bytes exactly; replace only current-season lines.
            original=csvfile.read_bytes();h=e.history_input(pin(csvfile),root,'M',season=2025,retain_prefix=False)
            suffix=''.join(buf.getvalue().splitlines(keepends=True)[1+h['prefix_count']:]).encode()
            csvfile.write_bytes(original[:h['prefix_size']]+suffix)
            newsha=reseal(root,m)
            with self.assertRaisesRegex(RepairError,'saved native classified row'):
                e.validate_bundle(root,newsha,cohort_inputs=plan['cohort_authority'])

    def test_saved_source_history_digest_rejects_rehashed_manifest(self):
        with tempfile.TemporaryDirectory() as td:
            plan,path,out,_=synthetic_cohort(Path(td));root,sha=write(plan,path,out)
            m=json.loads((root/'manifest.json').read_bytes());m['source_history_sha256']['M']='f'*64
            changed=reseal(root,m)
            with self.assertRaisesRegex(RepairError,'saved source histories differ'):
                e.validate_bundle(root,changed,cohort_inputs=plan['cohort_authority'])

if __name__=="__main__":unittest.main()
