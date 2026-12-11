"""Literal source-index controls; no acquisition/model imports or calls."""
import ast
import re
import unittest
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
SOURCE=ROOT/'elo/python/ski/polars/relay/startlist_scrape_races_team_sprint.py'
TREE=ast.parse(SOURCE.read_text())
FUNCTIONS={node.name:node for node in TREE.body if isinstance(node,ast.FunctionDef)}
namespace={'re':re}
exec(compile(ast.Module(body=[FUNCTIONS['team_number_suffix'],FUNCTIONS['format_team_name']],type_ignores=[]),str(SOURCE),'exec'),namespace)
suffix=namespace['team_number_suffix'];format_name=namespace['format_team_name']
# Retained 52107 source names from run48686343404, before any R model.
MEN35=['NORWAY 1','ITALY 1','UNITED STATES OF AMERICA 1','FINLAND 2','SWITZERLAND 1','SWITZERLAND 2','FRANCE 1','ITALY 2','FINLAND 1','AUSTRIA 1','SWEDEN 1','GERMANY','CZECHIA 1','FRANCE 2','UNITED STATES OF AMERICA 2','SWEDEN 2','SPAIN','GREAT BRITAIN','ESTONIA 1','SLOVENIA 1','AUSTRIA 2','POLAND 1','SLOVENIA 2','CANADA 1','KAZAKHSTAN 1','ESTONIA 2','AUSTRALIA','KAZAKHSTAN 2','FIS 1','CANADA 2','CZECHIA 2','UKRAINE','LATVIA','NORWAY 2','POLAND 2']
class TeamNumberingTests(unittest.TestCase):
    def test_exact_numeric_and_existing_roman_indices(self):
        for number,roman in enumerate(['I','II','III','IV'],1):
            self.assertEqual(format_name(f'NORWAY {number}'),f'NORWAY {roman}')
            self.assertEqual(format_name(f'NORWAY {roman}'),f'NORWAY {roman}')
        self.assertEqual(format_name('GERMANY'),'GERMANY I')
        self.assertEqual(format_name('GREAT BRITAIN'),'GREAT BRITAIN I')
    def test_distinct_physical_indices_resolve_distinct_supplied_game_ids(self):
        game={'NORWAY I':9001,'NORWAY II':9002}
        self.assertEqual([game[format_name(n)] for n in ['NORWAY 1','NORWAY 2']],[9001,9002])
    def test_unsupported_or_ambiguous_index_is_held(self):
        for name in ['','NORWAY 5','NORWAY 0','NORWAY 01','NORWAY 1A','NORWAY V','NORWAY A','NORWAY 1 II','NORWAY II EXTRA','NORWAY (2)','NORWAY II.']:
            with self.subTest(name=name),self.assertRaises(ValueError):suffix(name)
    def test_saved_35_names_preserve_unique_physical_indices(self):
        names=[format_name(n) for n in MEN35]
        self.assertEqual(len(names),35);self.assertEqual(len(set(names)),35)
        self.assertIn('FIS I',names)  # identity only, no game-eligibility assertion
        self.assertIn('FINLAND I',names);self.assertIn('FINLAND II',names)
    def test_producer_uses_verified_rule(self):
        producer=ast.unparse(FUNCTIONS['process_team_sprint_teams'])
        self.assertIn('team_suffix = team_number_suffix(fis_team_name)',producer)
        self.assertNotIn("' II' in fis_team_name",producer)
if __name__=='__main__':unittest.main()
