"""Official renamed roster members must retain their reviewed historical ID."""
import shutil
from cross_country_archive_identity import prediction_identity
from cross_country_results_identity import IdentityError
import ast
import tempfile
import traceback
import unittest
from pathlib import Path
from typing import Optional, Dict
from unittest.mock import Mock
import pandas as pd

SCRIPT = Path(__file__).with_name('startlist-scrape-races.py')

class PredictionAliasTests(unittest.TestCase):
    def test_terenteva_uses_reviewed_id_and_current_display_name(self):
        node = next(n for n in ast.parse(SCRIPT.read_text()).body if isinstance(n, ast.FunctionDef) and n.name == 'create_race_startlist')
        with tempfile.TemporaryDirectory() as directory:
            history = Path(directory) / 'ladies.csv'
            shutil.copyfile(SCRIPT.parent/'excel365/fis_identity_aliases.csv',Path(directory)/'fis_identity_aliases.csv')
            pd.DataFrame([{'ID':571,'Skier':'Natalia Nepryaeva','Nation':'Russia'}]).to_csv(history,index=False)
            namespace = dict(IdentityError=IdentityError,prediction_identity=prediction_identity,pd=pd, Path=Path, Optional=Optional, Dict=Dict, __file__=str(SCRIPT), traceback=traceback,
                             get_fis_startlist=lambda _: [('TERENTEVA Natalia','AIN')], get_fantasy_prices=lambda: {},
                             MANUAL_NAME_MAPPINGS={},convert_to_first_last=lambda _: 'Natalia TERENTEVA',
                             get_fantasy_price=lambda *args:0,get_latest_elo_scores=lambda _:pd.read_csv(history),
                             fuzzy_match_name=Mock(side_effect=AssertionError('Reviewed identity must precede fuzzy matching')),
                             get_elo_priority=lambda *args:['Elo'], get_race_specific_elo=lambda *args:1300,
                             get_recent_competitors=lambda *args:set())
            exec(compile(ast.Module(body=[node],type_ignores=[]),str(SCRIPT),'exec'),namespace)
            race = pd.Series({'Distance':20,'Technique':'F','City':'Ruka','Country':'Finland','Date':'11/29/2026'})
            result = namespace['create_race_startlist']('url',str(history),race,'ladies','Race1_Prob')
            self.assertIsNotNone(result)
            self.assertEqual(result.iloc[0]['ID'],571)
            self.assertEqual(result.iloc[0]['Skier'],'Natalia Terenteva')
            self.assertTrue(result.iloc[0]['In_FIS_List'])
            self.assertEqual(result.iloc[0]['Race1_Prob'],1)
