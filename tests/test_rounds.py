"""
No game may be dropped, whenever and however often the scraper is run.

The old rule was "highest stored ID, next ten": a game not finished at the time
was passed over for good as soon as a later one was stored. Leeds v Newcastle
(2026-09-14) went missing that way.
"""

import json
import sys
from datetime import date
from pathlib import Path

import pytest

pytest.importorskip('pandas')
pytest.importorskip('scipy')
pytest.importorskip('selenium')

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import odds_calculator  # noqa: E402
from odds_calculator import OddsCalculator  # noqa: E402
from scrapers import rounds  # noqa: E402
from tools.rebuild_elo import rebuild  # noqa: E402

FIRST = rounds.SEASON_FIRST_ID


# --- reading the page -------------------------------------------------------

@pytest.mark.parametrize('css, status', [
    ('match-status match-status--full-time ', 'full-time'),    # as seen live, 30 Dec 2026
    ('match-status match-status--pre-match ', 'pre-match'),
    ('match-status', None),
    ('', None),
    (None, None),
])
def test_parse_status(css, status):
    assert rounds.parse_status(css) == status


@pytest.mark.parametrize('text, today, expected', [
    ('Sat 26 Dec', date(2026, 12, 30), date(2026, 12, 26)),
    ('Wed 30 Dec', date(2027, 1, 1), date(2026, 12, 30)),      # was 2027-12-30
    ('Fri 1 Jan', date(2026, 12, 31), date(2027, 1, 1)),
    ('Mon 14 Sep', date(2027, 5, 1), date(2026, 9, 14)),       # months late
    ('Tue 29 Feb', date(2028, 3, 1), date(2028, 2, 29)),
    ('Sat 26 Dec 2026', date(2030, 1, 1), date(2026, 12, 26)),
])
def test_parse_match_date(text, today, expected):
    assert rounds.parse_match_date(text, today) == expected


def test_impossible_weekday_is_an_error_not_a_guess():
    with pytest.raises(ValueError):
        rounds.parse_match_date('Mon 26 Dec', date(2026, 12, 30))


# --- which games are tried --------------------------------------------------

class Season:
    """Stands in for the site: which IDs are finished, and which fail to load."""

    def __init__(self, calc, finished, broken=()):
        self.calc, self.finished, self.broken = calc, set(finished), set(broken)
        self.tried = []

    def __call__(self, match_ids):
        self.tried += match_ids
        saved = [{'match_id': i} for i in match_ids
                 if i in self.finished and i not in self.broken]
        self.calc.matches_data += saved
        return (saved,
                {i: 'pre-match' for i in match_ids if i not in self.finished},
                {i: 'timeout' for i in match_ids if i in self.broken})


def ids(first_round, last_round):
    return set(range(FIRST + (first_round - 1) * 10, FIRST + last_round * 10))


def run(tmp_path, stored, finished, broken=()):
    calc = OddsCalculator(data_dir=str(tmp_path))
    calc.matches_data = [{'match_id': i} for i in stored]
    calc.scrape_matches = site = Season(calc, finished, broken)
    failed = calc.scrape_season()
    return {m['match_id'] for m in calc.matches_data}, failed, site


def test_mid_round_run_then_the_rest_later(tmp_path, capsys):
    early = {FIRST + 170, FIRST + 173, FIRST + 179}     # includes the last ID of the round
    stored, failed, site = run(tmp_path, ids(1, 17), ids(1, 17) | early)
    assert stored == ids(1, 17) | early
    assert not failed
    assert 'Matchweek 18: 3 saved now, 3/10 stored, 7 not finished' in capsys.readouterr().out

    stored, _, _ = run(tmp_path, stored, ids(1, 18))
    assert stored == ids(1, 18)


def test_second_run_saves_nothing_new_and_looks_one_round_ahead(tmp_path):
    stored, failed, site = run(tmp_path, ids(1, 18), ids(1, 18))
    assert stored == ids(1, 18) and not failed
    assert set(site.tried) == ids(19, 19)


def test_skipped_weeks_are_caught_up_in_one_run(tmp_path):
    stored, _, _ = run(tmp_path, ids(1, 15), ids(1, 18))
    assert stored == ids(1, 18)


def test_postponed_game_is_retried_until_played_without_blocking(tmp_path):
    postponed = FIRST + 35
    stored, failed, _ = run(tmp_path, ids(1, 3), ids(1, 6) - {postponed})
    assert stored == ids(1, 6) - {postponed} and not failed
    stored, _, _ = run(tmp_path, stored, ids(1, 6))
    assert postponed in stored


def test_unreadable_game_is_reported_and_retried(tmp_path):
    bad = FIRST + 171
    stored, failed, _ = run(tmp_path, ids(1, 17), ids(1, 18), broken={bad})
    assert failed == {bad: 'timeout'} and bad not in stored
    stored, failed, _ = run(tmp_path, stored, ids(1, 18))
    assert bad in stored and not failed


def test_empty_start_and_finished_season(tmp_path):
    stored, _, _ = run(tmp_path, set(), ids(1, 1))
    assert stored == ids(1, 1)
    stored, _, site = run(tmp_path, ids(1, 38), ids(1, 38))
    assert site.tried == []


def test_ids_from_other_seasons_are_ignored():
    assert rounds.latest_round({1, 900001, 2562274, FIRST - 1}) == 0
    assert rounds.latest_round({FIRST + 9}) == 1
    assert rounds.latest_round({FIRST + 10}) == 2


# --- what gets stored -------------------------------------------------------

class Element:
    def __init__(self, text='', css=''):
        self.text, self.css = text, css

    def get_attribute(self, name):
        return self.css


class Page:
    """A match page whose score is readable whatever its status."""

    def __init__(self, status):
        self.status = status

    def get(self, url):
        pass

    def quit(self):
        pass

    def find_element(self, by, where):
        if 'matchStatus' in where:
            return Element(css=f'match-status {self.status}')
        for end, text in (('div[1]/span', 'Leeds'), ('div[3]/span', 'Newcastle'),
                          ('span[1]', '4'), ('span[3]', '1'), ('div/span', 'A Ref')):
            if where.endswith(end):
                return Element('Mon 14 Sep' if 'section' in where and end == 'span[1]' else text)
        raise AssertionError(where)


@pytest.fixture
def scrape(tmp_path, monkeypatch):
    def go(status):
        monkeypatch.setattr(odds_calculator, 'make_driver', lambda: Page(status))
        monkeypatch.setattr(odds_calculator, 'accept_cookies', lambda d: None)
        monkeypatch.setattr(odds_calculator.time, 'sleep', lambda s: None)
        monkeypatch.setattr(odds_calculator, 'scrape_match_stats', lambda d: {
            **{f'{s}_{k}': 0 for s in ('home', 'away') for k in ('yellow', 'red', 'booking_points')},
            'total_booking_points': 0, 'stats_scraped': True, 'stats_error': None,
            'advanced_stats': None})
        calc = OddsCalculator(data_dir=str(tmp_path))
        calc.current_elo = {'Leeds': 1800, 'Newcastle': 1850}
        return calc, calc.scrape_matches([FIRST + 35])
    return go


def test_finished_game_is_stored(scrape):
    calc, (saved, not_finished, failed) = scrape('match-status--full-time')
    assert not not_finished and not failed
    assert (saved[0]['home_goals'], saved[0]['away_goals']) == (4, 1)
    assert saved[0]['date'] == '2026-09-14'


@pytest.mark.parametrize('status', ['match-status--pre-match', 'match-status--live',
                                    'match-status--half-time', 'match-status--postponed'])
def test_unfinished_game_is_never_stored(scrape, status):
    calc, (saved, not_finished, failed) = scrape(status)
    assert calc.matches_data == [] and not saved and not failed
    assert list(not_finished) == [FIRST + 35]


def test_missing_status_is_a_failure_not_a_game_to_come(scrape):
    calc, (saved, not_finished, failed) = scrape('')
    assert calc.matches_data == [] and not not_finished
    assert 'layout' in failed[FIRST + 35]


# --- a late game is rated in its place --------------------------------------

def test_late_game_gives_the_same_ratings_as_if_never_missed(tmp_path):
    data = Path(__file__).resolve().parents[1] / 'data'
    full = json.loads((data / 'matches_data.json').read_text())
    late = next(m for m in full if m['match_id'] == 2645230)
    expected, _ = rebuild(json.loads(json.dumps(full)))

    calc = OddsCalculator(data_dir=str(tmp_path))
    calc.matches_data = [m for m in full if m is not late]
    before, _ = rebuild(calc.matches_data)
    assert before.current_elo != expected.current_elo

    late.pop('elo_processed')
    calc.matches_data.append(late)
    calc.update_elo_ratings()

    assert calc.current_elo == expected.current_elo
    dates = [m['date'] for m in calc.matches_data]
    assert dates == sorted(dates)
