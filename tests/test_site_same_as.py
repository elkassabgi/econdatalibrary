"""A page may give another address of ours (schema.org sameAs) only when that address exists.

Until 2026-12-24 every source page named two addresses that the generator had made up from the source id. The rule: each
address in a sameAs stands in CHECKED below. Add one only after a person has opened it."""
from __future__ import annotations

import glob
import html
import importlib.util
import json
import os
import re
import sqlite3

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHECKED = {
    "https://doi.org/10.5281/zenodo.21405120",
    "https://orcid.org/0000-0002-5926-7493",
    "https://hfdatalibrary.com", "https://econdatalibrary.com", "https://ipdatalibrary.com",
}
SAME_AS = re.compile(r"""["']?sameAs["']?\s*:\s*""", re.I)
OTHER_FORM = re.compile(r"""(?:itemprop|property)\s*=\s*["']?(?:schema:)?sameAs""", re.I)
MADE_UP = re.compile(r"huggingface\.co/datasets/econdatalibrary|zenodo\.org/communities/econdatalibrary", re.I)
TEXTS = (".html", ".json", ".xml", ".txt", ".js", ".ts", ".mjs", ".py", ".toml", ".cff", ".md", ".R", "DESCRIPTION", "_redirects")


def faults(text: str) -> list:
    """Every sameAs address that is not checked, in the JSON-LD and in its visible (escaped) copy; a form that this
    reader cannot read is a fault too."""
    text, out = html.unescape(text).replace("\\/", "/"), []
    for m in SAME_AS.finditer(text):
        try:
            value, _end = json.JSONDecoder().raw_decode(text, m.end())
        except ValueError:
            out.append("a sameAs that is no JSON")
            continue
        for v in value if isinstance(value, list) else [value]:
            if v not in CHECKED:
                out.append(str(v))
    out += ["a sameAs as an attribute"] * len(OTHER_FORM.findall(text))
    return out + MADE_UP.findall(text)


def _pages():
    return sorted(glob.glob(os.path.join(ROOT, "catalog", "site", "**", "*.html"), recursive=True)
                  + glob.glob(os.path.join(ROOT, "portal", "**", "*.html"), recursive=True))


def _read(path):
    with open(path, encoding="utf-8") as f:
        return f.read()


def test_no_page_names_an_unchecked_address():
    pages = _pages()
    assert len(pages) > 300, "the site was not read"
    assert not {os.path.basename(p): faults(_read(p)) for p in pages if faults(_read(p))}
    named = sum(len(SAME_AS.findall(html.unescape(_read(p)))) for p in pages)
    assert named >= 4, "the reader finds no sameAs at all: the index and the portal have some"


def test_no_public_text_or_client_names_a_made_up_address():
    seen, bad = 0, []
    for part in ("catalog", "portal", "clients", "mcp", "assistant", "api"):
        for d, dirs, files in os.walk(os.path.join(ROOT, part)):
            dirs[:] = [x for x in dirs if x not in ("node_modules", "__pycache__", ".wrangler")]
            for f in files:
                if f.endswith(TEXTS):
                    seen += 1
                    with open(os.path.join(d, f), encoding="utf-8", errors="replace") as fh:
                        if MADE_UP.search(fh.read().replace("\\/", "/")):
                            bad.append(os.path.join(d, f))
    assert seen > 350 and not bad


BAD = "https://huggingface.co/datasets/econdatalibrary-abs"


@pytest.mark.parametrize("planted", [
    f'"sameAs": ["{BAD}"]',
    f'"sameAs": "{BAD}"',
    f'"sameAs":\n  [\n "https://orcid.org/0000-0002-5926-7493",\n "{BAD}"\n]',
    f"&quot;sameAs&quot;: [&quot;{BAD}&quot;]",
    '"sameAs": ["https:\\/\\/huggingface.co\\/datasets\\/econdatalibrary-abs"]',
    '"sameAs": "https://example.org/a-copy"',
    '"sameAs": "https://doi.org/10.5281/zenodo.1"',
    "sameAs: broken",
    '<link itemprop="sameAs" href="https://example.org/">',
    f'<a href="{BAD}">copy</a>',
    '<a href="https://zenodo.org/communities/econdatalibrary">copy</a>',
])
def test_the_reader_finds_a_planted_address(planted):
    page = next(p for p in _pages() if os.path.basename(p) == "abs.html")
    assert not faults(_read(page))
    assert faults(_read(page).replace("</body>", planted + "</body>"))


def test_the_checked_addresses_pass():
    assert not faults(json.dumps({"sameAs": sorted(CHECKED)}))
    assert not faults(html.escape(json.dumps({"sameAs": sorted(CHECKED)})))


def test_the_generator_gives_a_source_no_second_address():
    spec = importlib.util.spec_from_file_location("gen_site_same_as", os.path.join(ROOT, "catalog", "gen_site.py"))
    gen = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen)
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE series (series_id, source_id, frequency, start_date, end_date, geography, last_updated)")
    con.execute("INSERT INTO series VALUES ('abs:x', 'abs', 'A', '2000-12-31', '2020-12-31', NULL, '2026-11-01')")
    roll = dict(con.execute(gen.ROLLUP_SQL, gen.forward_cutoffs("2026-11-18")).fetchone())
    lic = {"cc-by-4.0": {"reservable": 1, "commercial_ok": 1, "attribution_required": 1}}
    rec = gen.build_record("abs", {"name": "Test Office (TO)", "license_id": "cc-by-4.0"}, lic, roll, {})
    assert not faults(json.dumps(gen.dataset_jsonld(rec)))
    page = gen.render_dataset_page(rec)
    assert "<h2>Structured metadata</h2>" in page and "<h2>Access</h2>" in page and not faults(page)
