"""Focused national-selection rule controls; no histories, fits, or network."""
import ast
import re
import unittest
from datetime import datetime
from html.parser import HTMLParser
from pathlib import Path
from types import SimpleNamespace

# Execute the actual pure source declarations, keeping this test independent
# of optional history readers and transport dependencies.
source = Path(__file__).with_name('cross_country_fantasyxc_resolve.py')
tree = ast.parse(source.read_bytes())
names = {'_LineParser','html_lines','_looks_name_like','_split_pure_name_list','_timestamp',
         'closed_national_selections','apply_closed_selection_exclusions','FantasyXCResolveError'}
constants = {'POSITIVE_CUES','NEGATIVE_CUES','INJURY_CUES'}
nodes = [n for n in tree.body if getattr(n,'name',None) in names or
         isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id in constants for t in n.targets)]
ns = dict(re=re,datetime=datetime,HTMLParser=HTMLParser)
exec(compile(ast.fix_missing_locations(ast.Module(nodes,[])),str(source),'exec'),ns)
rule = ns['closed_national_selections']
Error = ns['FantasyXCResolveError']

def item(text, ident='10', root='10', stamp='2026-12-01T12:00:00Z'):
    return dict(status_id=ident,verified_thread_root_id=root,published_at=stamp,
                source_url='https://x.com/FantasyXC/status/'+ident,
                description_html='<p>'+text.replace('\n','<br/>')+'</p>')

def athlete(ident,name,nation):
    return SimpleNamespace(athlete_id=ident,name=name,nation=nation)

class ClosedNationalSelections(unittest.TestCase):
    def setUp(self):
        self.people={('L','1'):athlete('1','Alice Example','Sweden'),
                     ('L','2'):athlete('2','Beth Example','Sweden'),
                     ('M','3'):athlete('3','Carl Example','Sweden'),
                     ('L','4'):athlete('4','Dana Example','Finland')}
        self.events=[SimpleNamespace(sex=s,race_id=str(i))for s,i in [('L',100),('L',101),('M',200)]]
    def resolve(self,line,sex,_item):
        return [(s,a,'exact_canonical_name_tokens')for(s,_),a in self.people.items()if s==sex and a.name==line]
    def run_rule(self,items):
        return rule(items,self.events,self.people,self.resolve,{x['status_id']for x in items})
    def test_unlisted_zero_listed_unknown_other_sex_country_unchanged(self):
        rows=self.run_rule([item('Defending the Swedish colours in Trondheim are:\nWomen:\nAlice Example')])
        self.assertEqual([(r['sex'],r['canonical_athlete_id'],r['race_ids'],r['suggested_status'])for r in rows],[('L','2',['100','101'],'excluded')])
    def test_partial_no_negative(self):
        self.assertEqual(self.run_rule([item('Partial Swedish selection for Trondheim:\nWomen:\nAlice Example')]),[])
    def test_verified_continuation_keeps_all_members(self):
        self.assertEqual(self.run_rule([item('Defending the Swedish colours in Trondheim are:\nWomen:\nAlice Example\n(...)'),item('Beth Example','11')]),[])
    def test_missing_continuation_blocks(self):
        with self.assertRaises(Error):self.run_rule([item('Defending the Swedish colours in Trondheim are:\nWomen:\nAlice Example\n(...)')])
    def test_latest_complete_selection_replaces_older(self):
        rows=self.run_rule([item('Defending the Swedish colours in Trondheim are:\nWomen:\nAlice Example'),item('Defending the Swedish colours in Trondheim are:\nWomen:\nBeth Example','12','12','2026-12-02T12:00:00Z')])
        self.assertEqual([r['canonical_athlete_id']for r in rows],['1'])
    def test_unknown_member_does_not_close_scope(self):
        with self.assertRaises(Error):self.run_rule([item('Defending the Swedish colours in Trondheim are:\nWomen:\nNobody Known')])
    def test_later_addition_overrides_only_its_event(self):
        exclusions=self.run_rule([item('Defending the Swedish colours in Trondheim are:\nWomen:\nAlice Example')])
        proposed={('L','2','100'):{'observed_at':'2026-12-02T12:00:00Z','suggested_status':'confirmed'}}
        ns['apply_closed_selection_exclusions'](proposed,exclusions)
        self.assertEqual(proposed['L','2','100']['suggested_status'],'confirmed')
        self.assertEqual(proposed['L','2','101']['suggested_status'],'excluded')

    def test_existing_reviewed_native_prediction_namespace_remains_member(self):
        self.people['L','fis:99']=athlete('fis:99','Alice Example','Sweden')
        def resolve(line,sex,item):return [('L',self.people['L','1'],'reviewed_source_scoped_identity_v1')]
        x=item('Defending the Swedish colours in Trondheim are:\nWomen:\nAlice Example')
        rows=rule([x],self.events,self.people,resolve,{'10'},{('L','1'):'fis:99'})
        self.assertEqual([r['canonical_athlete_id']for r in rows],['2'])

    def test_so_far_header_or_continuation_never_closes(self):
        for items in [
            [item('Swedish selection for Trondheim so far:\nWomen:\nAlice Example')],
            [item('Defending the Swedish colours in Trondheim are:\nWomen:\nAlice Example'),
             item('That is the selection so far. More names to come.','11')],
        ]:
            with self.subTest(items=items):self.assertEqual(self.run_rule(items),[])

    def test_supported_comma_list_preserves_all_named_members(self):
        self.assertEqual(self.run_rule([item(
            'Defending the Swedish colours in Trondheim are:\nWomen: Alice Example, Beth Example')]),[])

    def test_wrong_country_member_blocks_without_false_survivor(self):
        with self.assertRaisesRegex(Error,'member country contradicts'):
            self.run_rule([item('Defending the Swedish colours in Trondheim are:\nWomen:\nAlice Example\nDana Example')])

    def test_unverified_source_cannot_close(self):
        self.assertEqual(self.run_rule([item('Defending the Swedish colours in Trondheim are:\nWomen:\nAlice Example',root=None)]),[])

if __name__=='__main__':unittest.main()
