"""
Which match IDs to try, and how to read a match page's status and date.

premierleague.com numbers a season's matches in blocks of ten, one block per
matchweek, and a postponed game keeps the ID of its original matchweek. So the
IDs still to collect can be worked out from the ones already stored, however
often or rarely the scraper is run.
"""

import re
from datetime import date, datetime

# First match ID of the season being scraped. Change this every August.
SEASON_FIRST_ID = 2645195
GAMES_PER_ROUND = 10
ROUNDS = 38

FULL_TIME = 'full-time'


def round_ids(number):
    first = SEASON_FIRST_ID + (number - 1) * GAMES_PER_ROUND
    return list(range(first, first + GAMES_PER_ROUND))


def missing_ids(number, stored):
    return [i for i in round_ids(number) if i not in stored]


def latest_round(stored):
    """The highest matchweek with a stored game; 0 before the season starts."""
    season = [i for i in stored
              if SEASON_FIRST_ID <= i < SEASON_FIRST_ID + ROUNDS * GAMES_PER_ROUND]
    return (max(season) - SEASON_FIRST_ID) // GAMES_PER_ROUND + 1 if season else 0


def parse_status(css_class):
    """
    'match-status match-status--full-time ' -> 'full-time'.

    None when there is no status, which means the page did not load or its
    layout changed. That is a failure, not a game still to be played.
    """
    found = re.search(r'match-status--([a-z-]+)', css_class or '')
    return found.group(1) if found else None


def parse_match_date(text, today=None):
    """
    'Sat 26 Dec' -> date(2026, 12, 26).

    The page leaves the year out. Adding the current year turns a December game
    scraped in January into one eleven months away, so the weekday decides
    instead: it differs between neighbouring years.
    """
    text = text.strip()
    try:
        return datetime.strptime(text, '%a %d %b %Y').date()
    except ValueError:
        pass
    today = today or date.today()
    for year in (today.year, today.year - 1, today.year + 1):
        try:
            day = datetime.strptime(f'{text} {year}', '%a %d %b %Y').date()
        except ValueError:      # 29 February outside a leap year
            continue
        if day.strftime('%a').lower() == text[:3].lower():
            return day
    raise ValueError(f'cannot place the date {text!r} in {today.year - 1}-{today.year + 1}')
