"""harvard_atlas: the HS code of a product is not a measure.

Until 2026-12 the column product_hs12_code of the two country-product files was read as one: 24,458 "series" that
hold the same code in every year.
"""
from jobs import ingest_harvard_atlas as job
from updater.strategies.fetchers import harvard_atlas as H

HEAD = "country_id,country_iso3_code,product_id,product_hs12_code,year,export_value,import_value\n"
BODY = (HEAD + "100,BGR,7,07,2023,5.5,6.5\n100,BGR,7,07,2024,7.5,\n").encode()
WANT = {"ATLAS:HS12:export_value:100:7": [(2023, 5.5), (2024, 7.5)], "ATLAS:HS12:import_value:100:7": [(2023, 6.5)]}


def _by_key(keys, dates, vals):
    out = {}
    for k, d, v in zip(keys, dates, vals):
        out.setdefault(k, []).append((d.year, v))
    return out


def test_the_fetcher_reads_the_measures_and_not_the_code():
    kinds = [u for u in H.SUBUNITS if u[3] == "hs12cp"]
    assert len(kinds) == 2
    for _out, _doi, _file, kind, prefix, label, _ratio in kinds:
        assert _by_key(*H._parse(kind, prefix, label, BODY)) == WANT


def test_the_first_loader_reads_the_same(monkeypatch, tmp_path):
    got = {}
    monkeypatch.setattr(job, "OUT", str(tmp_path))
    monkeypatch.setattr(job, "fetch", lambda _id: BODY)
    monkeypatch.setattr(job, "save", lambda k, d, v, out: got.update(_by_key(k, d, v)) or len(k))
    job.ingest_hs12_cp(1, "hs1")
    assert got == WANT
