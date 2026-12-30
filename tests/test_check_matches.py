"""
tools/check_matches.py must fail on each fault it exists for, and pass on the
real data. Also covers the chain order and promoted seeding in rebuild_elo.
"""

import copy
import json
import sys
import unittest
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools import rebuild_elo  # noqa: E402
from tools.check_matches import check, load_reference  # noqa: E402

DATA = ROOT / 'data'


def season(start_year, first_id, games=380):
    """A full double round robin of 20 teams, or the first `games` of it."""
    teams = [f'T{i:02d}' for i in range(20)]
    pairs = [(h, a) for h in teams for a in teams if h != a][:games]
    day = date(start_year, 8, 15)
    return [{'match_id': first_id + i, 'home_team': h, 'away_team': a,
             'date': (day + timedelta(days=i // 2)).isoformat(),
             'home_goals': 1, 'away_goals': 0} for i, (h, a) in enumerate(pairs)]


def reference(matches):
    return {(rebuild_elo.season_of(m['date']), m['home_team'], m['away_team']):
            (m['date'], m['home_goals'], m['away_goals']) for m in matches}


class TestCheck(unittest.TestCase):
    def setUp(self):
        self.matches = season(2024, 1) + season(2025, 1001, games=50)
        self.ref = reference(self.matches)

    def run_it(self, matches=None, ref=None, today='2025-10-01'):
        return check(self.matches if matches is None else matches,
                     self.ref if ref is None else ref, today=today)

    def assertOneError(self, errors, text):
        self.assertTrue(any(text in e for e in errors), errors)

    def test_clean_file_passes(self):
        self.assertEqual(self.run_it(), ([], []))

    def test_scoreless_artefact_is_not_a_game(self):
        self.matches.append({'match_id': 1000, 'date': '2025-08-14',
                             'home_team': 'Season', 'away_team': 'Start'})
        self.assertEqual(self.run_it(), ([], []))

    def test_finished_season_one_short_fails_even_without_a_csv(self):
        errors, _ = self.run_it(self.matches[1:], ref={})
        self.assertOneError(errors, '2024-25 is finished but has 379')

    def test_duplicate_cannot_stand_in_for_a_missing_game(self):
        """380 records, 379 games."""
        bad = self.matches[1:] + [dict(self.matches[5], match_id=999)]
        errors, _ = self.run_it(bad, ref={})
        self.assertOneError(errors, 'stored twice')
        self.assertOneError(errors, 'has 379 unique')

    def test_current_season_played_game_missing_fails(self):
        gone = self.matches.pop(400)
        errors, _ = self.run_it()
        self.assertEqual(len(errors), 1)
        self.assertIn(f"{gone['home_team']} 1-0 {gone['away_team']}", errors[0])

    def test_gap_warns_until_the_csv_arrives(self):
        ref = {k: v for k, v in self.ref.items() if v[0] < '2025-08-20'}
        self.matches.pop(425)
        errors, warnings = self.run_it(ref=ref)
        self.assertEqual(errors, [])
        self.assertOneError(warnings, 'no record for match ID(s) 1046')
        self.assertOneError(warnings, 'download the new CSV')

    def test_postponed_game_warns_but_does_not_fail(self):
        gone = self.matches.pop(425)
        del self.ref['2025-26', gone['home_team'], gone['away_team']]
        errors, warnings = self.run_it()
        self.assertEqual(errors, [])
        self.assertOneError(warnings, 'probably postponed')

    def test_wrong_date_and_wrong_score_fail(self):
        bad = copy.deepcopy(self.matches)
        bad[3]['date'] = '2024-12-01'
        bad[4]['home_goals'] = 9
        errors, _ = self.run_it(bad)
        self.assertOneError(errors, 'is stored with date 2024-12-01')
        self.assertOneError(errors, 'is stored as 9-0')

    def test_last_season_must_be_complete_once_summer_comes(self):
        self.assertEqual(self.run_it(ref={})[0], [])
        errors, _ = self.run_it(ref={}, today='2026-07-01')
        self.assertOneError(errors, '2025-26 is finished but has 50')


class TestRealData(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.matches = json.loads((DATA / 'matches_data.json').read_text())

    def test_match_file_is_complete(self):
        errors, _ = check(self.matches, load_reference(DATA))
        self.assertEqual(errors, [])

    def test_stored_ratings_are_what_a_rebuild_gives(self):
        """Weekly updates and a full rebuild must not drift apart."""
        calc, _ = rebuild_elo.rebuild(copy.deepcopy(self.matches))
        stored = json.loads((DATA / 'current_elo.json').read_text())
        self.assertEqual(calc.current_elo, {t: v['elo'] for t, v in stored.items()})


class TestPromotedSeeding(unittest.TestCase):
    def test_promoted_clubs_keep_what_they_earn(self):
        old = season(2025, 1)
        opener = {'match_id': 900, 'date': '2026-08-21', 'home_team': 'Hull City',
                  'away_team': 'T05', 'home_goals': 5, 'away_goals': 0}
        before, _ = rebuild_elo.rebuild(copy.deepcopy(old))
        after, _ = rebuild_elo.rebuild(copy.deepcopy(old) + [opener])
        seed = before.current_elo['Hull City']
        self.assertEqual(opener['home_elo'], seed)
        self.assertGreater(after.current_elo['Hull City'], seed)
        self.assertEqual(after.current_elo['Coventry City'], seed)


if __name__ == '__main__':
    unittest.main()
