"""Offline tests for the kite-process market gate (clock and NSE calendar are mocked)."""
from datetime import datetime
from unittest import mock

import pytest

import pkbrokers.bot.orchestrator as orch
from pkbrokers.bot.orchestrator import PKTickOrchestrator

TUESDAY, SATURDAY, SUNDAY = "Tue", "Sat", "Sun"
# 2027-01-05 is a Tuesday; 2027-01-02 a Saturday; 2027-01-03 a Sunday (IST clock times)
TUE_10AM = datetime(2027, 1, 5, 10, 0)
TUE_8PM = datetime(2027, 1, 5, 20, 0)
SAT_10AM = datetime(2027, 1, 2, 10, 0)  # the day the ticks bot started outside market days
SUN_10AM = datetime(2027, 1, 3, 10, 0)


def calendar(*entries, listName="CM"):
    return {listName: list(entries)}


def holiday(date, name="Holiday"):
    return {"tradingDate": date, "description": name, "morning_session": None, "evening_session": None}


def special(date, name="Special session"):
    return {"tradingDate": date, "description": name, "morning_session": "18:00-18:45", "evening_session": None}


class FakeResponse:
    def __init__(self, data):
        self._data = data

    def raise_for_status(self):
        return None

    def json(self):
        return self._data


@pytest.fixture
def gate():
    """Orchestrator without running __init__: the gate methods use no instance state."""
    return object.__new__(PKTickOrchestrator)


def run_gate(gate, now, payload=None, error=None):
    """Return (gate result, number of calendar requests)."""
    with mock.patch.object(orch.PKDateUtilities, "currentDateTime", return_value=now), \
         mock.patch.object(orch.requests, "get") as get:
        if error is not None:
            get.side_effect = error
        else:
            get.return_value = FakeResponse(payload if payload is not None else {"CM": []})
        result = gate.should_run_kite_process()
        return result, get.call_count


def test_saturday_morning_is_closed_when_calendar_lists_nothing(gate):
    """Regression: the log showed the kite process starting on Saturday 09:37 IST."""
    assert run_gate(gate, SAT_10AM) == (False, 1)


def test_sunday_is_closed(gate):
    assert run_gate(gate, SUN_10AM)[0] is False


def test_regular_weekday_in_market_hours_is_open(gate):
    assert run_gate(gate, TUE_10AM) == (True, 1)


def test_weekday_outside_market_hours_is_closed_and_makes_no_network_call(gate):
    assert run_gate(gate, TUE_8PM) == (False, 0)


def test_weekday_holiday_is_closed(gate):
    payload = calendar(holiday("05-Jan-2027", "Test holiday"))
    assert run_gate(gate, TUE_10AM, payload)[0] is False


def test_weekend_special_session_is_open(gate):
    """NSE opens on a few weekends a year: a listed session on a Saturday must open the gate."""
    payload = calendar(special("02-Jan-2027"))
    assert run_gate(gate, SAT_10AM, payload)[0] is True


def test_weekend_listed_without_session_stays_closed(gate):
    """Independence Day / Diwali-style weekend holidays carry no session: closed."""
    payload = calendar(holiday("02-Jan-2027", "Weekend holiday"))
    assert run_gate(gate, SAT_10AM, payload)[0] is False


def test_special_session_is_found_in_a_year_list(gate):
    payload = calendar(special("02-Jan-2027"), listName="CM2027")
    assert run_gate(gate, SAT_10AM, payload)[0] is True


def test_calendar_is_matched_on_the_ist_date_not_a_neighbouring_day(gate):
    payload = calendar(special("03-Jan-2027"))  # Sunday listed, today is Saturday
    assert run_gate(gate, SAT_10AM, payload)[0] is False


def test_unreadable_calendar_keeps_weekdays_open_and_weekends_closed(gate):
    assert run_gate(gate, TUE_10AM, error=OSError("offline"))[0] is True
    assert run_gate(gate, SAT_10AM, error=OSError("offline"))[0] is False


def test_malformed_calendar_entries_are_ignored(gate):
    payload = {"CM": ["not-a-dict", {"tradingDate": None}], "CM2027": "not-a-list"}
    assert run_gate(gate, TUE_10AM, payload)[0] is True


# ---- is_market_hours(): weekdays only --------------------------------------------------------

def run_is_market_hours(gate, now):
    with mock.patch.object(orch.PKDateUtilities, "currentDateTime", return_value=now), \
         mock.patch.object(orch.requests, "get") as get:
        result = gate.is_market_hours()
        return result, get.call_count


@pytest.mark.parametrize("now", [SAT_10AM, SUN_10AM, datetime(2027, 1, 2, 15, 0), datetime(2027, 1, 3, 9, 20)])
def test_is_market_hours_is_false_on_weekends_inside_the_clock_window(gate, now):
    """Regression: is_market_hours() used to return True on Saturday 09:37 IST."""
    assert run_is_market_hours(gate, now) == (False, 0)


def test_is_market_hours_is_true_on_a_weekday_inside_the_window(gate):
    assert run_is_market_hours(gate, TUE_10AM) == (True, 0)


def test_is_market_hours_is_false_on_a_weekday_outside_the_window(gate):
    assert run_is_market_hours(gate, TUE_8PM) == (False, 0)


def test_special_weekend_session_opens_should_run_but_not_is_market_hours(gate):
    """The documented choice: weekend special sessions are decided by the calendar, not by is_market_hours()."""
    payload = calendar(special("02-Jan-2027"))
    with mock.patch.object(orch.PKDateUtilities, "currentDateTime", return_value=SAT_10AM), \
         mock.patch.object(orch.requests, "get") as get:
        get.return_value = FakeResponse(payload)
        assert gate.is_market_hours() is False
        assert gate.should_run_kite_process() is True


def test_holiday_lookup_is_mocked_not_the_network(gate):
    """The calendar lookup itself is replaced here, so no request is made at all."""
    with mock.patch.object(orch.PKDateUtilities, "currentDateTime", return_value=TUE_10AM), \
         mock.patch.object(PKTickOrchestrator, "_nse_calendar_entry", return_value={}) as lookup:
        assert gate.should_run_kite_process() is True
        lookup.assert_called_once()
