"""Offline chronology/reply-completeness controls; no real identity or HTTP."""
import copy
import hashlib
import json
import unittest
from cross_country_fantasyxc_feed import acquire_feed, PROFILE_API_ROOT
from cross_country_fantasyxc_review import FantasyXCReviewError
from cross_country_announced_rosters import load_announced_rosters, event_selections
from cross_country_results_identity import load_history
import test_cross_country_participation_handoff as handoff

class CorrectionTests(unittest.TestCase):
    def fixture(self):
        h=handoff.ParticipationHandoffTests();h.setUp();self.addCleanup(h.doCleanups);return h

    def append(self,h,text,offset=0):
        post=copy.deepcopy(h.profile['results'][-1]);ident=str(2128500000000000000+offset)
        post.update(id=ident,url='https://x.com/FantasyXC/status/'+ident,
                    created_timestamp=1796308000+offset,text=text,replying_to=None,replies=0)
        h.profile['results'].append(post)

    def claims(self,h,name):
        h.resolve();h.validate();athletes,*_=load_history(h.men,h.ladies)
        claims=load_announced_rosters(h.overlay,logical_date=h.day,athletes=athletes)
        return {token:(event_selections(claims,sex='M',race_id=race).get(h.identities[name]).status
                       if event_selections(claims,sex='M',race_id=race).get(h.identities[name]) else None)
                for token,race in h.event['M'].items()}

    def test_later_closed_narrowing_retains_explicit_negative_omissions(self):
        h=self.fixture();self.append(h,'Updated Norwegian contenders in Trondheim:\nMen:\nErik Valnes (10K)');h.acquire()
        self.assertEqual(self.claims(h,'Erik Valnes'),{'10K':'confirmed','s':'excluded','20K':'excluded'})

    def test_later_closed_addition_and_wildcard_chronology(self):
        for withdraw_last in (True,False):
            with self.subTest(withdraw_last=withdraw_last):
                h=self.fixture()
                texts=['Norwegian Trondheim update: Erik Valnes withdraws from Trondheim',
                       'Updated Norwegian contenders in Trondheim:\nMen:\nErik Valnes (10K+s+20K)']
                if withdraw_last:texts.reverse()
                for i,text in enumerate(texts):self.append(h,text,i)
                h.acquire();got=self.claims(h,'Erik Valnes')
                self.assertEqual(set(got.values()),{'excluded' if withdraw_last else 'confirmed'})

    def test_additive_event_after_narrowing_does_not_reinstate_third_event(self):
        h=self.fixture();self.append(h,'Updated Norwegian contenders in Trondheim:\nMen:\nErik Valnes (10K)')
        self.append(h,'Trondheim update: Erik Valnes also adds sprint (s)',1);h.acquire()
        self.assertEqual(self.claims(h,'Erik Valnes'),{'10K':'confirmed','s':'confirmed','20K':'excluded'})

    def test_terminal_replies_without_marker_expand_then_block(self):
        h=self.fixture();h.profile['results']=[h.profile['results'][0],h.profile['results'][-1]]
        h.thread['thread']=h.thread['thread'][:3]
        report,requests=h.acquire();terminal=h.thread['thread'][-1]['id']
        self.assertEqual(requests,[h.thread['thread'][0]['id'],terminal])
        self.assertEqual(report['source']['capture_validation']['unresolved_reply_terminal_status_ids'],[terminal])
        h.resolve()
        with self.assertRaisesRegex(FantasyXCReviewError,'terminal is unresolved'):h.validate()

    def test_terminal_request_recovers_full_self_reply_chain(self):
        h=self.fixture();h.profile['results']=[h.profile['results'][0],h.profile['results'][-1]]
        requested=[]
        def fetch(seed):
            requested.append(seed)
            return json.dumps({**h.thread,'thread':h.thread['thread'][:3]} if len(requested)==1 else h.thread).encode()
        report=acquire_feed(logical_date=h.day,as_of=h.day,output_dir=h.feed.parent,report_path=h.feedreport,
            allow_network=True,payload=json.dumps(h.profile).encode(),source_url=PROFILE_API_ROOT+'?count=100&with_replies=1&since=1795132800',thread_fetcher=fetch,prefer_profile=True,now=h.clock)
        self.assertEqual(len(requested),2);self.assertEqual(report['source']['capture_validation']['unresolved_reply_terminal_status_ids'],[])
        h.resolve();h.validate()

    def test_observed_other_author_reply_can_close_terminal_without_self_continuation(self):
        h=self.fixture();alert=h.profile['results'][-1];alert['replies']=1
        other={'type':'status','id':'9000000000000000000','author':{'screen_name':'OtherReader'},
               'replying_to':{'screen_name':'FantasyXC','status':alert['id']},'text':'Thanks'}
        requested=[]
        def fetch(seed):
            requested.append(seed)
            return json.dumps({'code':200,'thread':[alert,other]} if seed==alert['id'] else h.thread).encode()
        report=acquire_feed(logical_date=h.day,as_of=h.day,output_dir=h.feed.parent,report_path=h.feedreport,
            allow_network=True,payload=json.dumps(h.profile).encode(),source_url=PROFILE_API_ROOT+'?count=100&with_replies=1&since=1795132800',thread_fetcher=fetch,prefer_profile=True,now=h.clock)
        self.assertIn(alert['id'],requested);self.assertEqual(report['source']['capture_validation']['unresolved_reply_terminal_status_ids'],[])
        h.resolve();h.validate()
        # Counter metadata alone cannot stand in for an actual raw native reply.
        other['replying_to']['status']='999';h2=self.fixture();h2.profile['results'][-1]['replies']=1
        def missing(seed):return json.dumps({'code':200,'thread':[h2.profile['results'][-1],other]} if seed==alert['id'] else h2.thread).encode()
        acquire_feed(logical_date=h2.day,as_of=h2.day,output_dir=h2.feed.parent,report_path=h2.feedreport,
            allow_network=True,payload=json.dumps(h2.profile).encode(),source_url=PROFILE_API_ROOT+'?count=100&with_replies=1&since=1795132800',thread_fetcher=missing,prefer_profile=True,now=h2.clock)
        h2.resolve()
        with self.assertRaisesRegex(FantasyXCReviewError,'terminal is unresolved'):h2.validate()

    def test_handoff_replays_raw_coverage_and_rejects_forged_complete_flag(self):
        h=self.fixture();h.thread['thread']=h.thread['thread'][:3];h.profile['results']=[h.profile['results'][0],h.profile['results'][-1]]
        h.acquire();h.resolve()
        feed=json.loads(h.feed.read_text());feed['source']['capture_validation']['unresolved_reply_terminal_status_ids']=[]
        h.feed.write_text(json.dumps(feed));report=json.loads(h.feedreport.read_text());report['source']=feed['source']
        report['outputs'][h.feed.name]['sha256']=hashlib.sha256(h.feed.read_bytes()).hexdigest();h.feedreport.write_text(json.dumps(report));h.resolve()
        with self.assertRaisesRegex(FantasyXCReviewError,'coverage receipt differs'):h.validate()

    def test_one_observed_self_child_does_not_certify_unseen_second_branch(self):
        from cross_country_fantasyxc_feed import unresolved_reply_terminals
        rows=[{'status_id':'1','source_reply_count':2,'self_reply_to_status_id':''},
              {'status_id':'2','source_reply_count':0,'self_reply_to_status_id':'1'}]
        self.assertEqual(unresolved_reply_terminals(rows),['1'])
        rows[0]['source_observed_other_reply_ids']=['3']
        self.assertEqual(unresolved_reply_terminals(rows),[])

    def test_unrelated_unresolved_comment_is_not_a_country_or_person_exclusion(self):
        h=self.fixture();post=copy.deepcopy(h.profile['results'][-1]);post.update(id='123000',url='https://x.com/FantasyXC/status/123000',text='Unrelated television discussion',replying_to=None,replies=1)
        h.profile['results'].append(post)
        def fetch(seed):return json.dumps({'code':200,'thread':[post]} if seed==post['id'] else h.thread).encode()
        report=acquire_feed(logical_date=h.day,as_of=h.day,output_dir=h.feed.parent,report_path=h.feedreport,
            allow_network=True,payload=json.dumps(h.profile).encode(),source_url=PROFILE_API_ROOT+'?count=100&with_replies=1&since=1795132800',thread_fetcher=fetch,prefer_profile=True,now=h.clock)
        self.assertIn(post['id'],report['source']['capture_validation']['unresolved_reply_terminal_status_ids'])
        h.resolve();receipt=h.validate();self.assertFalse(receipt['facts']['unknown_country_or_person_means_absent'])

if __name__=='__main__':unittest.main()
