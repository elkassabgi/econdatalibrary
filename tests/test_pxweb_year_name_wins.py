"""A dimension that is the year by its name is never put into the series key while the date comes from another dimension.

Codes of regions (1901, 2030) and goods (2009) read as years. Without the publisher's time flag the resolver takes the
dimension whose codes parse best, and a year axis with positional codes ('0', '1') or marked codes ('2020p') loses."""
from __future__ import annotations

import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core import pxweb  # noqa: E402

REGION = ["1901", "1902", "2030"]


def pick(ids, codes, **kw):
    i = pxweb.resolve_time_dim(ids, codes, **kw)
    return None if i is None else ids[i]


def test_the_year_by_name_wins_over_codes_that_look_like_years():
    assert pick(["Region", "Tid"], [REGION, ["2019", "2020p", "2021p"]]) == "Tid"


def test_a_year_with_positional_codes_is_taken_by_its_labels():
    assert pick(["Region", "Ár"], [REGION, ["0", "1"]], dim_labels=[["a", "b", "c"], ["2010", "2011"]]) == "Ár"


def test_a_year_without_any_date_gives_no_axis_and_not_the_other_one():
    assert pick(["Region", "Year"], [REGION, ["0", "1"]]) is None
    assert pick(["Region", "Year"], [REGION, ["0", "1"]], dim_labels=[REGION, ["first", "second"]]) is None


def test_the_flag_of_the_publisher_still_decides_alone():
    assert pick(["Obdobje", "Leto"], [["2019", "2020"], ["0", "1"]], meta_time_code="Obdobje") == "Obdobje"


@pytest.mark.parametrize("month", ["Mánuður", "Month", "Mesec", "Kuu", "Quarter"])
def test_a_month_or_a_quarter_beside_an_unnamed_date_axis_changes_nothing(month):
    assert pick(["Obdobje", month], [["2019", "2020"], ["1", "2"]]) == "Obdobje"


def test_an_axis_without_a_known_name_is_still_found_by_its_values():
    assert pick(["Sex", "Obdobje"], [["1", "2"], ["2019", "2020"]]) == "Obdobje"


def test_every_year_name_is_a_time_name():
    assert pxweb.YEAR_NAMES <= pxweb.TIME_CODES
