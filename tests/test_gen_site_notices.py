"""The warning boxes of a source page: one box for each notice, and a notice for some series says for how many."""
from __future__ import annotations

import importlib.util
import json
import os

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.fixture(scope="module")
def G():
    spec = importlib.util.spec_from_file_location("gen_site_notices_under_test", os.path.join(ROOT, "catalog", "gen_site.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _n(name, **more):
    return {"title": f"T {name}.", "text": f"X <{name}>.", "action": f"A {name}.", **more}


def test_one_box_for_each_notice_and_the_number_of_series(G, monkeypatch):
    monkeypatch.setitem(G.SOURCE_NOTICES, "made", [_n("many", scope={"ids": ["made:1"]}, series=1234), _n("one", scope={"ids": ["made:2"]}, series=1), _n("whole")])
    box = G.source_notice_html("made")
    assert box.count('role="alert"') == 3
    assert box.index("T whole.") < box.index("T many.") < box.index("T one.")          # the whole source first
    assert "X &lt;many&gt;. <b>A many.</b> This warning is for 1,234 series of this source. Each of them shows it" in box
    assert "<b>A one.</b> This warning is for 1 series of this source. The series shows it" in box
    assert "<b>A whole.</b></div>" in box and box.count("This warning is for") == 2


def test_a_note_about_a_part_of_a_table_is_no_alert(G, monkeypatch):
    monkeypatch.setitem(G.SOURCE_NOTICES, "made", _n("part", own="Only {words}.", scope={"ids": {"made:1": ["men", "Part: men"]}}, series=1200))
    box = G.source_notice_html("made")
    assert box.startswith('<div class="callout meta"><b>T part.</b>') and "role=" not in box and "warning" not in box.lower()
    assert "This note is for 1,200 series of this source." in box


def test_the_notices_of_today_do_not_change(G):
    with open(os.path.join(ROOT, "catalog", "source_notices.json"), encoding="utf-8") as f:
        for sid, n in json.load(f).items():
            if isinstance(n, dict) and "scope" not in n:
                assert G.source_notice_html(sid) == (f'<div class="callout meta" role="alert"><b>{G.esc(n["title"])}</b> {G.esc(n["text"])} '
                                                     f'<b>{G.esc(n["action"])}</b></div>')
    assert G.source_notice_html("no_such_source") == ""
