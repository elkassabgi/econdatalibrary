"""T0 plan item B26: the list of old econdl-api configurations, and the rename at S13."""
import os
import re
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools.selfhost import stale_worker_configs as sw  # noqa: E402

WORKTREES = sw.worktrees
OLD = 'name = "econdl-api"\nmain = "src/index.ts"\n'


def put(base: Path, text=OLD, name="wrangler.toml") -> Path:
    d = base / "api" / "worker"
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_text(text, encoding="utf-8", newline="\n")
    return d / name


def real_git(live: Path, wt: Path):
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@t", "-c", "init.defaultBranch=main", "-C", str(live)]
    for cmd in (["init", "-q"], ["add", "-A"], ["commit", "-qm", "x"], ["worktree", "add", "-q", str(wt)]):
        subprocess.run([*git, *cmd], check=True)


@pytest.fixture
def world(tmp_path, monkeypatch):
    """A live checkout, a worktree outside every parent, and a parent with one clone of each kind. The worktree list
    is faked here (git is slow on a busy disk); test_with_a_real_git and the no-git test use the real one."""
    live, wt, par = tmp_path / "live", tmp_path / "far" / "away" / "wt", tmp_path / "par"
    put(live)
    put(wt)
    monkeypatch.setattr(sw, "worktrees", lambda repo: [str(live), str(wt), str(tmp_path / "pruned")])
    put(par / "direct")
    put(par / "agent" / "repo")
    put(par / "new", OLD + '[vars]\nFORWARD = "on"\n')
    put(par / "off", OLD + '[vars]\nFORWARD = "off"\n')
    put(par / "soak", OLD.replace("econdl-api", "econdl-api-soak"), "wrangler.soak.toml")
    (par / "nothing").mkdir()

    def run(*extra):
        return sw.main(["--repo", str(live), "--live", str(live), "--parents", str(par), *extra])
    run.live, run.wt, run.par, run.tmp = live, wt, par, tmp_path
    return run


def rows(path):
    return {r[1]: r[0] for r in (ln.split("\t") for ln in Path(path).read_text(encoding="utf-8").splitlines()[1:])}


def test_every_stale_place_is_found_and_the_others_are_not_listed_for_rename(world, capsys):
    out = world.tmp / "l.tsv"
    assert world("--out", str(out)) == 0, capsys.readouterr()
    got = rows(out)
    want = {world.wt: "RENAME", world.live: "LIVE", world.par / "direct": "RENAME",
            world.par / "agent" / "repo": "RENAME", world.par / "new": "CURRENT", world.par / "off": "RENAME"}
    want = {str(k / "api" / "worker" / "wrangler.toml"): v for k, v in want.items()}
    want[str(world.par / "soak" / "api" / "worker" / "wrangler.soak.toml")] = "OTHER"
    assert got == want


@pytest.mark.parametrize("name, text", [
    ("wrangler.toml", "name = \n"),                                    # does not parse
    ("wrangler.toml", 'main = "src/index.ts"\n'),                      # no name
    ("wrangler.jsonc", "{ not json"),
])
def test_a_file_that_cannot_be_judged_is_a_failure_not_a_pass(world, name, text, capsys):
    put(world.par / "broken", text, name)
    assert world() == 1
    assert "LOOK 1" in capsys.readouterr().out


def test_a_jsonc_config_and_an_environment_name_are_seen(world):
    put(world.par / "j", '{\n  // old\n  "name": "econdl-api",\n  "vars": {},\n}\n', "wrangler.jsonc")
    put(world.par / "e", 'name = "x"\n[env.prod]\nname = "econdl-api"\n')
    out = world.tmp / "l.tsv"
    world("--out", str(out))
    got = rows(out)
    assert got[str(world.par / "j" / "api" / "worker" / "wrangler.jsonc")] == "RENAME"
    assert got[str(world.par / "e" / "api" / "worker" / "wrangler.toml")] == "RENAME"


def test_with_a_real_git_a_worktree_of_the_repo_and_of_another_clone_are_found(tmp_path):
    live, wt, par = tmp_path / "live", tmp_path / "a" / "b" / "wt", tmp_path / "par"
    clone, hidden = par / "clone2", tmp_path / "hidden" / "deep" / "x"
    put(live)
    put(clone)
    real_git(live, wt)
    real_git(clone, hidden)
    out = tmp_path / "l.tsv"
    args = ["--repo", str(live), "--live", str(live), "--parents", str(par), "--out", str(out)]

    def want(cls):
        return {str(k / "api" / "worker" / "wrangler.toml"): c for k, c in
                {live: "LIVE", wt: cls, clone: cls, hidden: cls}.items()}
    assert sw.main(args) == 1 and rows(out) == want("ACTIVE"), "just used: somebody works there"
    for g in (clone / ".git", live / ".git" / "worktrees" / "wt", clone / ".git" / "worktrees" / "x"):
        age(g, 49)
    assert sw.main(args) == 0 and rows(out) == want("RENAME"), "quiet for 49 h"
    age(clone / ".git", 1)                                              # used after the review: that one row is refused
    assert sw.main(["--live", str(live), "--apply", str(out)]) == 1
    left = [k for k in (live, wt, clone, hidden) if (k / "api" / "worker" / "wrangler.toml").exists()]
    assert left == [live, clone]


def age(gitdir: Path, hours: float):
    assert (gitdir / "HEAD").exists()
    t = time.time() - hours * 3600
    for n in ("HEAD", "index", "logs/HEAD"):
        if (gitdir / n).exists():
            os.utime(gitdir / n, (t, t))


@pytest.mark.parametrize("fault", ["no HEAD", "not a gitdir line", "lock"])
def test_a_checkout_that_cannot_be_judged_is_in_use(tmp_path, fault):
    g = tmp_path / ".git"
    assert not sw.in_use(str(tmp_path), 48), "no git at all: nothing can commit the rename"
    if fault == "not a gitdir line":
        g.write_text("x")
    else:
        g.mkdir()
        if fault == "lock":
            (g / "HEAD").write_text("x")
            age(g, 49)
            assert not sw.in_use(str(tmp_path), 48)
            (g / "index.lock").write_text("")
    assert sw.in_use(str(tmp_path), 48)


@pytest.mark.skipif(os.name != "nt", reason="a junction")
def test_the_live_checkout_through_a_junction_is_live_and_is_never_renamed(world):
    link = world.par / "link"
    subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(world.live)], check=True, capture_output=True)
    cfg = link / "api" / "worker" / "wrangler.toml"
    assert [r[0] for r in sw.classify(str(link), str(world.live), [], 48)] == ["LIVE"]
    row = ("RENAME", str(cfg), sw.WORKER, "", sw.sha_of(str(cfg)))
    assert sw.move([row], str(world.live), 48) == 1 and cfg.exists()


def test_the_places_file_gives_the_parents_and_the_folder_to_leave(world, capsys):
    p, out = world.tmp / "places.txt", world.tmp / "l.tsv"
    p.write_text(f"# local\n{world.par}\n\nleave {world.par / 'direct'}\n", encoding="utf-8")
    base = ["--repo", str(world.live), "--live", str(world.live)]
    assert sw.main([*base, "--places", str(p), "--out", str(out)]) == 1, "a row that stays is not a pass"
    assert rows(out)[str(world.par / "direct" / "api" / "worker" / "wrangler.toml")] == "LEFT"
    assert "0 ACTIVE and 1 LEFT" in capsys.readouterr().out
    assert sw.main([*base, "--apply", str(out)]) == 0
    assert (world.par / "direct" / "api" / "worker" / "wrangler.toml").exists()
    assert sw.main(base) == 2, "no parent folder: refused"
    p.write_text("relative/folder\n")
    assert sw.main([*base, "--places", str(p)]) == 2


@pytest.mark.parametrize("line", ["{gone}", "leave {gone}"])
def test_a_folder_of_the_places_file_that_does_not_exist_stops_the_run_with_its_name(world, capsys, line):
    p, out, gone = world.tmp / "places.txt", world.tmp / "l.tsv", world.tmp / "typing_fault"
    p.write_text(f"{world.par}\n" + line.format(gone=gone) + "\n", encoding="utf-8")
    base = ["--repo", str(world.live), "--live", str(world.live), "--out", str(out)]
    assert sw.main([*base, "--places", str(p)]) == 2 and not out.exists()
    assert str(gone) in capsys.readouterr().err
    assert sw.main([*base, "--parents", str(world.par), "--also", str(gone)]) == 2


@pytest.mark.parametrize("text, cls", [
    (OLD + '[vars]\nFORWARD = "on"\n[env.p]\nname = "econdl-api"\n', "RENAME"),     # an env gets no top-level vars
    (OLD + '[vars]\nFORWARD = "on"\n[env.p]\nname = "econdl-api"\n[env.p.vars]\nFORWARD = "on"\n', "CURRENT"),
    ('name = "econdl"\n[vars]\nFORWARD = "on"\n[env.api]\nmain = "x"\n', "RENAME"),  # <name>-<env> is econdl-api
    (OLD + '[vars]\nFORWARD = "on"\n[env.test]\nmain = "x"\n', "CURRENT"),           # econdl-api-test is another worker
])
def test_forward_counts_for_each_target_of_the_name(tmp_path, text, cls):
    put(tmp_path / "c", text)
    assert [r[0] for r in sw.classify(str(tmp_path / "c"), str(tmp_path / "live"), [], 48)] == [cls]


@pytest.mark.parametrize("where", ["api/worker", "."])
def test_a_deploy_redirect_is_said(world, where):
    d = world.par / "direct" / where / ".wrangler" / "deploy"
    d.mkdir(parents=True)
    (d / "config.json").write_text("{}")
    out = world.tmp / "l.tsv"
    assert world("--out", str(out)) == 1
    assert rows(out)[str((d / "config.json").resolve())] == "LOOK"


def test_no_folder_name_of_this_computer_is_in_the_public_file():
    """The search folders come from a local file. Only the live checkout, which main names already, is in the code."""
    src = Path(sw.__file__).read_text(encoding="utf-8")
    assert re.findall(r"[A-Z]:\\+[^\s\"']*", src) == [sw.LIVE]


def test_a_config_above_api_worker_is_said(world, capsys):
    """Wrangler searches upwards: with api/worker/wrangler.toml renamed it would take this one."""
    (world.par / "direct" / "wrangler.toml").write_text(OLD)
    assert world() == 1
    assert "a config above api/worker" in capsys.readouterr().out


def test_no_git_list_or_no_live_checkout_is_never_a_clean_answer(world, capsys, monkeypatch):
    with monkeypatch.context() as m:
        m.setattr(sw, "worktrees", WORKTREES)                         # the real one, on a folder that does not exist
        assert sw.main(["--repo", str(world.par / "none"), "--live", str(world.live), "--parents", str(world.par)]) == 2
    assert sw.main(["--repo", str(world.live), "--live", str(world.tmp / "x"), "--parents", str(world.par)]) == 1


def test_apply_renames_only_the_reviewed_rows_and_undo_puts_them_back(world, capsys):
    out = world.tmp / "l.tsv"
    world("--out", str(out))
    before = {p: Path(p).read_bytes() for p in rows(out)}
    late = put(world.par / "late")                                     # made after the review: not touched
    base = ["--live", str(world.live)]
    assert sw.main([*base, "--apply", str(out)]) == 0
    for p, c in rows(out).items():
        assert Path(p).exists() == (c != "RENAME")
        assert Path(p + sw.SUFFIX).exists() == (c == "RENAME")
    assert late.exists()
    world("--out", str(world.tmp / "again.tsv"))
    assert [p for p, c in rows(world.tmp / "again.tsv").items() if c == "RENAME"] == [str(late)]
    assert sw.main([*base, "--apply", str(out)]) == 0, "a second run is not an error"
    assert sw.main([*base, "--undo", str(out)]) == 0
    assert {p: Path(p).read_bytes() for p in before} == before


@pytest.mark.parametrize("fault", ["changed", "target", "live", "elsewhere", "gone"])
def test_apply_refuses_each_planted_fault_and_does_the_rest(world, fault, capsys):
    out = world.tmp / "l.tsv"
    world("--out", str(out))
    p = world.par / "direct" / "api" / "worker" / "wrangler.toml"
    text = out.read_text(encoding="utf-8")
    if fault == "changed":
        p.write_text(OLD + "# new\n")
    elif fault == "target":
        Path(str(p) + sw.SUFFIX).write_text("keep me")
    elif fault == "gone":
        p.unlink()
    elif fault == "live":
        text = text.replace("LIVE\t", "RENAME\t")
    else:
        other = world.tmp / "wrangler.toml"
        other.write_text(OLD)
        text += "\t".join(["RENAME", str(other), "econdl-api", "", sw.sha_of(str(other))]) + "\n"
    out.write_text(text, encoding="utf-8")
    assert sw.main(["--live", str(world.live), "--apply", str(out)]) == 1
    said = capsys.readouterr().out
    assert said.count("NOT DONE") == 1
    assert (world.live / "api" / "worker" / "wrangler.toml").exists()
    if fault == "elsewhere":
        assert other.exists()
    if fault in ("changed", "target"):
        assert p.exists()
    assert not (world.par / "off" / "api" / "worker" / "wrangler.toml").exists(), "the other rows are done"


def test_a_list_that_is_not_ours_or_is_empty_is_refused(world, capsys):
    bad = world.tmp / "x.tsv"
    bad.write_text("RENAME\t/a\n")
    assert sw.main(["--apply", str(bad)]) == 2
    bad.write_text("\t".join(sw.HEAD) + "\n")
    assert sw.main(["--apply", str(bad)]) == 2


def test_the_name_is_the_one_in_the_repositorys_own_config():
    worker, _fwd, _sha = sw.parse(os.path.join(ROOT, "api", "worker", "wrangler.toml"))
    assert worker == sw.WORKER
