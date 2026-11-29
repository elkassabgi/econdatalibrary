"""core.r2_util.client(write=False, require_read_key=True): the read-only key pair, or a refusal - never the
write key, never a mix (2026-11-29, after the owner created the read-only R2 key).

Every value here is a dummy; no test reads a .env (load_env is replaced) and no request is sent.
"""
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core import r2_util  # noqa: E402

EP = "https://example.invalid"
WRITE = {"R2_WRITE_ENDPOINT": EP, "R2_WRITE_ACCESS_KEY_ID": "wkeyid", "R2_WRITE_SECRET_ACCESS_KEY": "wsecret"}
READ = {"R2_READ_ACCESS_KEY_ID": "rkeyid", "R2_READ_SECRET_ACCESS_KEY": "rsecret"}


@pytest.fixture
def env(monkeypatch):
    holder = {}
    monkeypatch.setattr(r2_util, "load_env", lambda: dict(holder))
    return holder


def _signing_pair(s3):
    f = s3._request_signer._credentials.get_frozen_credentials()
    return f.access_key, f.secret_key


def test_both_pairs_set_the_read_pair_signs(env):
    env.update(WRITE, **READ)
    c = r2_util.read_key_creds()
    assert (c["key"], c["secret"], c["mode"], c["endpoint"]) == ("rkeyid", "rsecret", "read-key", EP)
    s3 = r2_util.client(write=False, require_read_key=True)
    assert _signing_pair(s3) == ("rkeyid", "rsecret")
    assert getattr(s3, "_econ_cutover_guard", False) and getattr(s3, "_econ_cutover_guard_all", False)


def test_control_the_default_path_is_unchanged(env):
    """The old behaviour stays for every other caller: write=False with no read pair takes the write pair."""
    env.update(WRITE)
    assert _signing_pair(r2_util.client(write=False)) == ("wkeyid", "wsecret")
    assert r2_util.creds(write=False)["mode"] == "read"           # the old, misleading label - unchanged


@pytest.mark.parametrize("present", [{}, {"R2_READ_ACCESS_KEY_ID": "rkeyid"},
                                     {"R2_READ_SECRET_ACCESS_KEY": "rsecret"}])
def test_a_missing_read_name_refuses_and_never_mixes(env, monkeypatch, present):
    env.update(WRITE, **present)
    built = []
    monkeypatch.setattr(r2_util, "_boto3_client", lambda *a, **k: built.append(a))
    with pytest.raises(r2_util.ReadKeyMissing) as ei:
        r2_util.client(write=False, require_read_key=True)
    msg = str(ei.value)
    assert built == [] and "R2_READ_" in msg
    assert not any(v in msg for v in ("wkeyid", "wsecret", "rkeyid", "rsecret"))   # names only, never a value


@pytest.mark.parametrize("placeholder", ["...", "changeme", "", "TODO"])
def test_a_placeholder_read_value_is_absent(env, placeholder):
    env.update(WRITE, R2_READ_ACCESS_KEY_ID=placeholder, R2_READ_SECRET_ACCESS_KEY="rsecret")
    with pytest.raises(r2_util.ReadKeyMissing):
        r2_util.read_key_creds()


def test_the_write_key_pasted_into_the_read_slot_is_refused(env):
    env.update(WRITE, R2_READ_ACCESS_KEY_ID="wkeyid", R2_READ_SECRET_ACCESS_KEY="wsecret")
    with pytest.raises(r2_util.ReadKeyMissing) as ei:
        r2_util.read_key_creds()
    assert "wkeyid" not in str(ei.value).replace("R2_WRITE", "").replace("R2_READ", "")


def test_no_endpoint_at_all_is_refused(env):
    env.update(READ)
    with pytest.raises(r2_util.ReadKeyMissing):
        r2_util.read_key_creds()


def test_a_read_endpoint_wins_over_the_write_endpoint(env):
    env.update(WRITE, **READ, R2_READ_ENDPOINT="https://read.example.invalid")
    assert r2_util.read_key_creds()["endpoint"] == "https://read.example.invalid"


def test_write_true_with_require_read_key_is_a_caller_error(env):
    env.update(WRITE, **READ)
    with pytest.raises(ValueError):
        r2_util.client(write=True, require_read_key=True)


def test_a_real_environment_variable_wins_over_the_env_file(tmp_path, monkeypatch):
    """The real load_env (not faked): .env carries one read id, the process environment another -> the
    environment's value signs, as load_env documents for CI."""
    envfile = tmp_path / ".env"
    envfile.write_text("R2_WRITE_ENDPOINT=https://example.invalid\nR2_WRITE_ACCESS_KEY_ID=wkeyid\n"
                       "R2_WRITE_SECRET_ACCESS_KEY=wsecret\nR2_READ_ACCESS_KEY_ID=file_rid\n"
                       "R2_READ_SECRET_ACCESS_KEY=file_rsecret\n", encoding="utf-8")
    monkeypatch.setattr(r2_util, "ENV", str(envfile))
    for k in list(os.environ):
        if k.startswith(("R2_READ_", "R2_WRITE_")):
            monkeypatch.delenv(k, raising=False)
    assert (r2_util.read_key_creds()["key"], r2_util.read_key_creds()["secret"]) == ("file_rid", "file_rsecret")
    monkeypatch.setenv("R2_READ_ACCESS_KEY_ID", "env_rid")
    monkeypatch.setenv("R2_READ_SECRET_ACCESS_KEY", "env_rsecret")
    assert (r2_util.read_key_creds()["key"], r2_util.read_key_creds()["secret"]) == ("env_rid", "env_rsecret")


def test_after_t0_the_read_key_client_refuses_every_call(env, tmp_path, monkeypatch):
    from core import cutover
    env.update(WRITE, **READ)
    flag = tmp_path / "CUTOVER"
    flag.write_text("")
    monkeypatch.setattr(cutover, "FLAG_PATH", str(flag))
    s3 = r2_util.client(write=False, require_read_key=True)
    with pytest.raises(cutover.CutoverRefused):
        s3.head_object(Bucket="b", Key="k")
