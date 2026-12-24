"""T0 plan item B14: the exact permissions of the CI token that replaces CLOUDFLARE_API_TOKEN at S8b.

The owner creates the token from PERMISSIONS below. This file fails when a workflow that still runs after S2 starts to
use CLOUDFLARE_API_TOKEN, or when the wrangler commands behind it change, so that the list cannot go out of date in
silence. Sources (read 2026-12-23): developers.cloudflare.com/d1/observability/metrics-analytics (d1 insights needs
Account Analytics Read), .../api/resources/d1 (list and query accept D1 Read), .../pages/configuration/api (Pages
needs Edit). Not proven here: a run with the real token (the plan's receipt is a green billing-guard and deploy-site
run after S8b).
"""
import ast
import os
import re
import subprocess
import sys

import pytest
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
WF = os.path.join(ROOT, ".github", "workflows")
NAME = "CLOUDFLARE_API_TOKEN"

# Account permissions, account resources = this one account. Nothing else: no D1 Edit, no R2, no Workers Scripts.
PERMISSIONS = {
    ("D1", "Read"): "billing-guard: d1 list, d1 insights (database name to id), the hf registration count (a SELECT)",
    ("Account Analytics", "Read"): "billing-guard: wrangler d1 insights reads the GraphQL analytics",
    ("Cloudflare Pages", "Edit"): "deploy-site: wrangler pages deploy",
}
# They write D1 or R2 and are disabled at S2, before the token changes.
STOPPED_AT_S2 = {"updater-daily.yml", "updater-heavy.yml", "sec-edgar-daily.yml"}
USES_IT_AFTER = {"billing-guard.yml", "deploy-site.yml"}

# each wrangler command in tools/billing_guard.py -> what it needs
GUARD_COMMANDS = {
    ("d1", "insights"): {("D1", "Read"), ("Account Analytics", "Read")},
    ("d1", "list"): {("D1", "Read")},
    ("d1", "execute"): {("D1", "Read")},
    ("r2", "bucket"): set(),                # context lines only; printed as UNMEASURED without an R2 permission
}


def users(folder=WF):
    out = set()
    for f in os.listdir(folder):
        if f.endswith((".yml", ".yaml")):
            text = open(os.path.join(folder, f), encoding="utf-8").read()
            yaml.safe_load(text)
            code = "\n".join(ln for ln in text.splitlines() if not ln.lstrip().startswith("#"))
            if re.search(r"secrets\s*(\.|\[\s*['\"])\s*" + NAME + r"\b|secrets:\s*inherit|toJSON\(\s*secrets", code):
                out.add(f)
    return out


def wrangler_calls(src):
    """[(first word, second word), the whole list] of each literal wrangler argument list."""
    out = []
    for n in ast.walk(ast.parse(src)):
        if isinstance(n, ast.List):
            w = [e.value if isinstance(e, ast.Constant) else None for e in n.elts]
            if "wrangler" in w:
                i = w.index("wrangler")
                out.append(((w[i + 1], w[i + 2]), w))
    return out


def guard_src():
    return open(os.path.join(ROOT, "tools", "billing_guard.py"), encoding="utf-8").read()


def test_only_the_known_workflows_use_the_token():
    assert users() == STOPPED_AT_S2 | USES_IT_AFTER


def test_control_a_new_user_in_any_form_is_seen(tmp_path):
    for i, form in enumerate(("${{ secrets.%s }}" % NAME, "${{ secrets['%s'] }}" % NAME, "${{ toJSON(secrets) }}")):
        (tmp_path / f"w{i}.yml").write_text(f'jobs:\n  a:\n    env:\n      T: "{form}"\n')
    (tmp_path / "no.yml").write_text(f"# secrets.{NAME}\njobs: {{}}\n")
    assert users(str(tmp_path)) == {"w0.yml", "w1.yml", "w2.yml"}


def test_every_wrangler_command_of_the_billing_guard_is_covered():
    calls = wrangler_calls(guard_src())
    assert {c for c, _ in calls} == set(GUARD_COMMANDS)
    needed = set().union(*GUARD_COMMANDS.values()) | {("Cloudflare Pages", "Edit")}
    assert needed == set(PERMISSIONS)


def test_the_billing_guard_sends_one_plain_select_to_d1():
    sql = [w[w.index("--command") + 1] for c, w in wrangler_calls(guard_src()) if c == ("d1", "execute")]
    assert len(sql) == 1 and re.match(r"SELECT\b", sql[0]) and ";" not in sql[0], "D1 Read cannot run a write"


def test_the_site_deploy_is_a_pages_deploy_and_nothing_else():
    steps = yaml.safe_load(open(os.path.join(WF, "deploy-site.yml"), encoding="utf-8"))["jobs"]["deploy"]["steps"]
    with_token = [s for s in steps if NAME in str(s)]
    assert len(with_token) == 1 and with_token[0]["with"]["command"].startswith("pages deploy ")
    assert "secrets" not in with_token[0]["with"]


def test_the_list_holds_no_write_to_the_data():
    assert [p for p in PERMISSIONS if p[1] != "Read"] == [("Cloudflare Pages", "Edit")]


@pytest.mark.parametrize("answers", [True, False])
def test_a_bucket_size_that_was_not_read_is_never_a_price(monkeypatch, answers):
    from tools import billing_guard as bg

    def run(cmd, **kw):
        out = "object_count: 5\nbucket_size: 1.0 TB\n" if answers else ""
        return subprocess.CompletedProcess(cmd, 0 if answers else 1, out, "")
    monkeypatch.setattr(bg.subprocess, "run", run)
    text, gb = bg.bucket_sizes()
    assert ("UNMEASURED for 3 of 3" in text) == (not answers)
    assert ("/mo at" in text) == answers
    assert gb == (3 * 1024 if answers else None)


@pytest.mark.parametrize("gb", [None, 100.0])
def test_the_month_line_never_prices_a_storage_that_was_not_read(monkeypatch, capsys, gb):
    """Neither the account analytics nor `r2 bucket info` answered: the line says UNMEASURED, not $0."""
    from tools import billing_guard as bg
    monkeypatch.setattr(bg, "_DEGRADED", [])
    monkeypatch.setattr(bg, "_MEASURED", dict(bg._MEASURED, r2_gb_avg=None))
    monkeypatch.setattr(bg, "insights", lambda db: (0, 0))
    monkeypatch.setattr(bg, "account_analytics", lambda: "no analytics")
    monkeypatch.setattr(bg, "bucket_sizes", lambda: ("sizes", gb))
    monkeypatch.setattr(bg, "d1_storage_gb", lambda: 1.0)
    monkeypatch.setattr(bg, "hf_registrations_24h", lambda: 5)
    monkeypatch.setattr(bg, "send_alert", lambda *a: None)
    monkeypatch.setattr(bg.subprocess, "run", lambda *a, **k: pytest.fail("a command was run"))
    bg.main()
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if "R2 storage" in ln and "/mo" in ln)
    assert ("R2 storage UNMEASURED" in line and "priced at ZERO" in line) == (gb is None), line
    assert ("R2 storage $" in line) == (gb is not None), line
    if gb is None:
        assert line.startswith("PARTIAL MONTH FLOOR")
