"""Rows that have the publisher's time axis in the series key are not merged by any of the nine fetchers.

The date of such a row was read from another dimension (a region code 1901, a goods code 2009). Right rows go in, also
when the table has a second dimension that is called a year."""
from __future__ import annotations

import datetime as dt

import pytest

pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from core import pxweb  # noqa: E402
from tests import test_keep_table_width as K  # noqa: E402

env = K.env                 # one Env for each of the nine sources
REG = [str(y) for y in range(K.Y - 11, K.Y + 1)]      # region codes that look like years, some later than the stored date


class YearPub(K.Pub):
    """A second dimension called Year beside the axis that the publisher flags."""

    def variables(self, tcode):
        return [{**v, "code": "Year"} if v["code"] == "SEX" else v for v in super().variables(tcode)]


def seed(env, reg=K.REG, second="SEX"):
    """The oldest year of the table is stored: some fetchers read their list of tables from the store."""
    env.mp.setattr(env, "key", lambda r, s: f"{env.prefix}:REG={r}:{second}={s}", raising=False)
    env.store([K.OLD[0]], reg=reg)
    return pq.read_table(env.path)


def test_a_date_from_the_region_is_named_and_not_merged(env):
    real = pxweb.resolve_time_dim
    env.mp.setattr(pxweb, "resolve_time_dim",
                   lambda ids, codes, **kw: ids.index("REG") if "REG" in ids else real(ids, codes, **kw))
    held = seed(env, REG)
    r = env.run(K.Pub(reg=REG), limit=10**6)
    assert pq.read_table(env.path).to_pylist() == held.to_pylist()
    assert r.status == "partial" and "rows not merged, the time axis" in str(r.error), (r.status, r.error)


@pytest.mark.parametrize("pub,second", [(K.Pub, "SEX"), (YearPub, "Year")])
def test_right_rows_go_in(env, pub, second):
    seed(env, second=second)
    r = env.run(pub(), limit=10**6)
    assert env.held() == {y: 36 for y in K.OLD + K.NEW}
    assert "not merged" not in str(r.error)


def rows(*keys):
    return [(k, dt.date(2020, 12, 31), 1.0) for k in keys]


@pytest.mark.parametrize("name", ["Tid", "Ár", "Vuosi", "Aasta", "LETO", "timeperiod_y"])
def test_without_a_flag_the_name_is_the_sign(name):
    assert f"the time axis {name} is" in pxweb.time_in_key(rows("T:REG=1", f"T:REG=2:{name}=2020:SEX=1"), "T")


@pytest.mark.parametrize("part", ["Mánuður=1", "Quarter=2", "Year of birth=1911", "REG=Year", "Year"])
def test_a_month_a_year_of_birth_or_a_code_is_not_the_sign(part):
    assert pxweb.time_in_key(rows(f"T:{part}"), "T") is None


def test_with_a_flag_only_the_flagged_axis_is_the_sign():
    assert pxweb.time_in_key(rows("DST:BYGV22:AAR=2025"), "BYGV22", "Tid") is None
    assert pxweb.time_in_key(rows("T:Tid=2025"), "T", "Tid")
    assert pxweb.time_in_key([], "T", "Tid") is None
