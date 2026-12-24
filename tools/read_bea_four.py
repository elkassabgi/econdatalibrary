"""Read InputOutput, ITA, MNE and six yearly tables of GDPbyIndustry from BEA's service, and keep the answers as they came.

    python tools/read_bea_four.py --out R [--max-questions 800] [--until 2026-12-26T07:30Z] [--stop-file F ...]

It reads only, and writes only under --out: one R/<question>.json.gz with the rows of BEA for each question, and R/_read.json, which
names every question with its number of rows, its sha256 and the time. tools/prepare_bea_four.py makes the series from them
without asking BEA again. The same command goes on where it stopped: an answer that is there is not asked again.

About 640 questions: 10 for the input-output tables, one for each area and frequency of ITA, one for each of the twelve MNE tables
and each year, 6 for GDPbyIndustry. They go through jobs/ingest_bea_full.call(strict=True) with BEA's rate limits, and the run
ends at the first answer that is not an answer (Questions in tools/fetch_bea_regional_api.py). BEA's own "no data" is an answer:
it is kept as a file without rows.

THE KEY IS NEVER PRINTED AND NEVER WRITTEN. An answer that contains it is refused.

EXIT CODE: 0 = every question has its answer. 2 = stopped, start it again. 3 = the time or the stop file."""
from __future__ import annotations

import argparse
import datetime as dt
import gzip
import json
import logging
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import bea_four as B                                                       # noqa: E402
from tools.build_bea_regional import sha256                                          # noqa: E402
from tools.fetch_bea_regional_api import Questions, Stop                             # noqa: E402


def words(pv: dict, T) -> dict:
    """BEA's names for the codes, from its lists of parameter values (catalog_manifest.json)."""
    return {"InputOutput": T._lookup(pv["InputOutput"]["TableID"]), "Indicator": T._lookup(pv["ITA"]["Indicator"]),
            "Area": T._lookup(pv["ITA"]["AreaOrCountry"]), "GDPbyIndustry": T._lookup(pv["GDPbyIndustry"]["TableID"]),
            "Industry": T._lookup(pv["GDPbyIndustry"]["Industry"])}


def questions(pv: dict, keys) -> dict:
    """{name of the answer: the parameters}. The part before the last point but one or two is a name of bea_four.FILES: see file_name()."""
    q = {f"InputOutput.T{t}": {"datasetname": "InputOutput", "TableID": t, "Year": "ALL"} for t in B.IO_TABLES}
    lost = {t for t in keys(pv["InputOutput"]["TableID"])} ^ set(B.IO_TABLES)
    lost |= {f"ITA {f}" for f in set(keys(pv["ITA"]["Frequency"])) ^ set(B.ITA_FREQ)}
    if lost:
        raise SystemExit(f"BEA's list and core/bea_four.py do not name the same tables or frequencies: {sorted(lost)}")
    for f in B.ITA_FREQ:
        for area in keys(pv["ITA"]["AreaOrCountry"]):
            q[f"ITA.{f}.{area}"] = {"datasetname": "ITA", "Indicator": "ALL", "AreaOrCountry": area, "Frequency": f, "Year": "ALL"}
    for t in B.GDP_TABLES:
        q[f"GDPbyIndustry.components_freqA.{t}"] = {"datasetname": "GDPbyIndustry", "TableID": t, "Industry": "ALL", "Frequency": "A", "Year": "ALL"}
    for d, c in B.MNE_FILES:
        for y in keys(pv["MNE"]["Year"]):
            if str(y).isdigit():
                q[f"MNE.{d}_{c}.{y}"] = {"datasetname": "MNE", "DirectionOfInvestment": d, "Classification": c, "Country": "all",
                                         "Industry": "all", "SeriesID": "all", "Year": y}
    odd = [n for n in q if not re.fullmatch(r"[A-Za-z0-9_.-]+", n)]
    if odd or len({n.lower() for n in q}) != len(q):
        raise SystemExit(f"these names cannot be file names: {odd[:5]}")
    return q


def file_name(question: str) -> str:
    """The name in bea_four.FILES that the answer belongs to."""
    return ".".join(question.split(".")[:2])


def load(folder: str) -> tuple:
    """({name in FILES: the rows of all its answers}, words, the newest day of an answer) of a complete reading. Refused: anything else."""
    with open(os.path.join(folder, "_read.json"), encoding="utf-8") as f:
        read = json.load(f)
    lost = sorted(set(read["questions"]) - set(read["answers"]))
    if lost:
        raise SystemExit(f"the reading is not complete, {len(lost)} answers are missing: {lost[:3]}")
    out = {n: [] for n in B.FILES}
    for q, x in read["answers"].items():
        path = os.path.join(folder, q + ".json.gz")
        if sha256(path) != x["sha256"]:
            raise SystemExit(f"{q}: the file is not the answer that was read")
        with gzip.open(path, "rt", encoding="utf-8") as f:
            out[file_name(q)] += json.load(f)
    return out, read["words"], max(x["at"] for x in read["answers"].values())[:10]


def save(path: str, write) -> None:
    write(path + ".part")
    os.replace(path + ".part", path)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter, allow_abbrev=False)
    ap.add_argument("--out", required=True)
    ap.add_argument("--max-questions", type=int, default=800)
    ap.add_argument("--until", type=lambda s: dt.datetime.strptime(s, "%Y-%m-%dT%H:%MZ").replace(tzinfo=dt.timezone.utc))
    ap.add_argument("--stop-file", action="append", default=[])
    a = ap.parse_args(argv)
    from jobs import ingest_bea_full as ing                                          # noqa: PLC0415 - its import asks for the key
    from pipeline import title_bea as T                                              # noqa: PLC0415
    logging.disable(logging.CRITICAL)
    asked = Questions(ing._session(), a.max_questions, ing._classify_error)
    ing._session = lambda: asked

    def say(text) -> None:
        print(re.sub(re.escape(ing.KEY), "***", str(text), flags=re.I) if ing.KEY else text, flush=True)

    pv = ing.load_manifest()["param_values"]
    todo, index = questions(pv, ing._keys), os.path.join(a.out, "_read.json")
    os.makedirs(a.out, exist_ok=True)
    read = {"questions": sorted(todo), "answers": {}, "words": words(pv, T)}
    if os.path.exists(index):
        with open(index, encoding="utf-8") as f:
            have = json.load(f)
        if have["questions"] != read["questions"]:
            raise SystemExit(f"{a.out} is a reading of other questions")
        read["answers"] = have["answers"]

    def note() -> None:
        def write(p):
            with open(p, "w", encoding="utf-8", newline="\n") as f:
                json.dump(read, f, indent=1, sort_keys=True, ensure_ascii=False)
        save(index, write)

    note()
    for q, params in todo.items():
        if q in read["answers"]:
            continue
        why = next((f"{p} is there" for p in a.stop_file if os.path.exists(p)), None)
        if why or (a.until and dt.datetime.now(dt.timezone.utc) >= a.until):
            say(f"stopped, because {why or 'the time is over'}. {len(read['answers'])} of {len(todo)} answers. Start the same command again to go on")
            return 3
        try:
            rows = ing.call(strict=True, **params)
        except Stop as e:
            say(f"STOPPED at {q}, {e}. {len(read['answers'])} of {len(todo)} answers are kept. Start the same command again to go on")
            return 2
        except Exception as e:                                                       # noqa: BLE001 - the text can hold the key
            say(f"FAILED {q}: {type(e).__name__}. {len(read['answers'])} of {len(todo)} answers are kept")
            return 2
        text = json.dumps(rows, ensure_ascii=False, separators=(",", ":"))
        if ing.KEY and ing.KEY.lower() in text.lower():
            say(f"FAILED {q}: the answer holds the key. It is not kept")
            return 2
        path = os.path.join(a.out, q + ".json.gz")
        save(path, lambda p, text=text: open_gz(p, text))
        read["answers"][q] = {"rows": len(rows), "sha256": sha256(path), "at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")}
        note()
        say(f"{len(read['answers'])}/{len(todo)} {q}: {len(rows):,} rows")
    say(f"complete: {len(todo)} answers, {sum(x['rows'] for x in read['answers'].values()):,} rows, {asked.asked} questions in this run")
    return 0


def open_gz(path: str, text: str) -> None:
    with gzip.open(path, "wt", encoding="utf-8", newline="\n") as f:
        f.write(text)


if __name__ == "__main__":
    sys.exit(main())
